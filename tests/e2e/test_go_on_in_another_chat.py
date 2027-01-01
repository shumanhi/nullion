"""A person goes on in Telegram, the web app or the phone where they stopped in another chat of their own.

Real handler, routing, SQLite and two programs that share the database. Only the model is a fixture.
"""
from dataclasses import replace
from datetime import UTC, datetime, timedelta
import json
import os
from statistics import mean
import time

import pytest

from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E only")
OWNER, PHONE, WEB = "telegram:90600", "web:second", "web:desk1"
MARK = "newest messages of the same person in their other private chats"


@pytest.fixture
def world(tmp_path, monkeypatch):
    from nullion.config import NullionSettings, TelegramSettings
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_TELEGRAM_OPERATOR_CHAT_ID", "90600")
    return runtime, NullionSettings(telegram=TelegramSettings(operator_chat_id="90600", chat_enabled=True))


def said(runtime, chat, message, reply, *, minutes=5, **fields):
    at = datetime.now(UTC) - timedelta(minutes=minutes)
    runtime.store.add_conversation_event({
        "event_type": "conversation.chat_turn", "conversation_id": chat, "turn_id": f"{chat}-{minutes}",
        "created_at": at.isoformat(), "workspace_id": "workspace_admin", "user_message": message,
        "assistant_reply": reply, "tool_results": [], **fields})
    runtime.checkpoint(force=True)


def ask(world, chat, message, *, relation=None, reply_context=None):
    """What the model gets for this message, in a program that did not hold the other chat in memory."""
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.chat_operator import handle_chat_operator_message
    from nullion.tools import ToolRegistry

    runtime, settings = world
    runtime.active_tool_registry = ToolRegistry()
    seen, checks = [], []

    class Model:
        def create(self, **kwargs):
            if any(tool["name"] == "SelectTurnRelationship" for tool in kwargs.get("tools") or ()):
                checks.append(json.dumps([kwargs["system"], kwargs["messages"]], ensure_ascii=False))
                return {"stop_reason": "tool_use", "content": [{"type": "tool_use", "id": "r",
                        "name": "SelectTurnRelationship", "input": relation or {"relationship": "separate", "confidence": 0.9}}]}
            if (reply := workflow_provider_reply(kwargs, completion=True)) is not None:
                return reply
            seen.append(json.dumps([kwargs.get("system"), kwargs.get("messages")], ensure_ascii=False))
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "Alles klar."}]}

    model = Model()
    reply = handle_chat_operator_message(
        # Telegram names its chats without the app.
        runtime, message, chat_id=chat.removeprefix("telegram:"), settings=settings, model_client=model,
        agent_orchestrator=AgentOrchestrator(model_client=model), append_activity_trace=False, allow_mini_agents=False,
        **({"reply_context": reply_context} if reply_context else {}))
    assert reply and seen
    return seen, checks


@pytest.mark.parametrize("message", ["und am Freitag?", "金曜日は？", "and what about Friday?"])
@pytest.mark.parametrize("before,now", [(OWNER, PHONE), (PHONE, OWNER), (WEB, PHONE)])
def test_the_last_exchange_elsewhere_is_known_here_without_another_model_call(world, message, before, now):
    from nullion.runtime import bootstrap_persistent_runtime

    said(world[0], before, "Hat das Museum am Donnerstag offen?", "Ja, von 10 bis 18 Uhr.")
    other_program = bootstrap_persistent_runtime(world[0].checkpoint_path)
    seen, checks = ask((other_program, world[1]), now, message)
    assert MARK in seen[-1] and "Museum am Donnerstag" in seen[-1] and "von 10 bis 18 Uhr" in seen[-1]
    assert ("Telegram" if before == OWNER else "the web app") in seen[-1]
    assert len(seen) == 1 and not checks


def test_an_exchange_that_another_program_saved_later_is_read_from_the_database(world):
    from nullion.runtime import bootstrap_persistent_runtime

    other_program = bootstrap_persistent_runtime(world[0].checkpoint_path)
    said(world[0], PHONE, "Wie hoch ist der Turm?", "76 Meter.")
    seen, _ = ask((other_program, world[1]), OWNER, "und der andere?")
    assert "76 Meter" in seen[-1]


def test_a_new_chat_and_a_reset_are_a_fresh_start(world):
    from nullion.session_stop import reset_conversation_session
    from nullion.web_app import _note_fresh_web_chat

    runtime = world[0]
    said(runtime, OWNER, "Hat das Museum offen?", "Ja.")
    _note_fresh_web_chat(runtime, {"conversation_id": WEB, "started_anew": True})
    assert MARK not in ask(world, WEB, "und am Freitag?")[0][-1]
    # Asked again by the page, it never cuts off what was said in this chat since then.
    resets = len(runtime.store.list_conversation_events(WEB, event_types=("conversation.session_reset",)))
    _note_fresh_web_chat(runtime, {"conversation_id": WEB, "started_anew": True})
    assert len(runtime.store.list_conversation_events(WEB, event_types=("conversation.session_reset",))) == resets == 1
    # A reset in the other chat closes what was said there, too.
    reset_conversation_session(runtime, OWNER, history_retained=True)
    assert "Museum" not in ask(world, PHONE, "und am Freitag?")[0][-1]


@pytest.mark.parametrize("chat,private", [("telegram:-100777", False), ("telegram:555", False), ("web:shared", True)])
def test_only_the_owners_own_private_chats_are_read(world, chat, private):
    said(world[0], chat, "geheimes Thema", "geheime Antwort")
    assert ("geheime Antwort" in ask(world, PHONE, "und am Freitag?")[0][-1]) is private


def test_a_member_and_the_owner_never_see_each_others_chats(world, monkeypatch, tmp_path):
    from nullion import users

    path = tmp_path / "users.json"
    path.write_text(json.dumps({"multi_user_enabled": True, "users": [
        {"user_id": "nora", "display_name": "Nora", "role": "member", "telegram_chat_id": "555", "active": True}]}))
    monkeypatch.setattr(users, "_USERS_PATH", path)
    said(world[0], "telegram:555", "Noras Thema", "Noras Antwort", workspace_id="workspace_nora")
    said(world[0], OWNER, "mein Thema", "meine Antwort", minutes=6)
    assert "Noras" not in ask(world, PHONE, "und am Freitag?")[0][-1]
    theirs = lambda chat: users.is_same_persons_private_chat(chat, world[1], principal_id="user:nora")  # noqa: E731
    assert theirs("telegram:555") and not any(map(theirs, (OWNER, PHONE, "telegram:556", "slack:C1:user:U1")))
    assert "mein" not in ask(world, "telegram:555", "und am Freitag?")[0][-1]


def test_a_paired_phone_is_a_chat_of_its_person(world, monkeypatch, tmp_path):
    from nullion import users
    from nullion.other_chats import recent_exchanges

    if not hasattr(users, "MESSAGING_CHANNELS"):
        pytest.skip("This version has no phone app")
    path = tmp_path / "users.json"
    path.write_text(json.dumps({"multi_user_enabled": True, "users": [
        {"user_id": "nora", "display_name": "Nora", "role": "member", "telegram_chat_id": "555", "active": True}]}))
    monkeypatch.setattr(users, "_USERS_PATH", path)
    said(world[0], "phone:admin", "mein Thema", "meine Antwort")
    said(world[0], "phone:nora", "Noras Thema", "Noras Antwort", minutes=6)

    def read(chat, principal):
        return [(row.chat, row.message) for row in recent_exchanges(world[0], chat, is_theirs=lambda other:
            users.is_same_persons_private_chat(other, world[1], principal_id=principal))]

    assert read(OWNER, "telegram_chat") == read(WEB, "telegram_chat") == [("the phone app", "mein Thema")]
    assert read("telegram:555", "user:nora") == [("the phone app", "Noras Thema")]


def test_a_person_who_writes_on_the_phone_finds_only_their_own_telegram_chat(world, monkeypatch, tmp_path):
    from nullion import users
    from nullion.other_chats import recent_exchanges

    if not hasattr(users, "MESSAGING_CHANNELS"):
        pytest.skip("This version has no phone app")
    path = tmp_path / "users.json"
    path.write_text(json.dumps({"multi_user_enabled": True, "users": [
        {"user_id": "nora", "display_name": "Nora", "role": "member", "telegram_chat_id": "555", "active": True}]}))
    monkeypatch.setattr(users, "_USERS_PATH", path)
    from nullion.config import PhoneSettings

    world = world[0], replace(world[1], phone=PhoneSettings(enabled=True))
    said(world[0], OWNER, "mein Thema", "meine Antwort")
    said(world[0], "telegram:555", "Noras Thema", "Noras Antwort", minutes=6)
    for chat, principal, message in (("phone:admin", "telegram_chat", "mein Thema"), ("phone:nora", "user:nora", "Noras Thema")):
        assert users.personal_details_allowed(chat, world[1], principal_id=principal)
        found = recent_exchanges(world[0], chat, is_theirs=lambda other: users.is_same_persons_private_chat(
            other, world[1], principal_id=principal))
        assert [(row.chat, row.message) for row in found] == [("Telegram", message)]
    seen, _ = ask(world, "phone:admin", "und am Freitag?")
    assert "meine Antwort" in seen[-1] and "Noras" not in seen[-1]


def test_nothing_goes_into_a_group(world):
    said(world[0], PHONE, "geheimes Thema", "geheime Antwort")
    from nullion.users import personal_details_allowed

    assert not personal_details_allowed("telegram:-100777", world[1], principal_id="telegram_chat")
    assert not personal_details_allowed("slack:C1:user:U1", world[1], principal_id="telegram_chat")


def test_old_exchanges_and_reports_of_jobs_stay_out(world):
    said(world[0], OWNER, "altes Thema", "alt", minutes=49 * 60)
    said(world[0], OWNER, "Bericht", "Tagesbericht", source="cron")
    assert MARK not in ask(world, PHONE, "und am Freitag?")[0][-1]
    # Somebody who went on here an hour later is no longer in the other chat.
    said(world[0], OWNER, "mittleres Thema", "mittel", minutes=300)
    said(world[0], PHONE, "Hafenrundfahrt?", "Um 12.", minutes=30)
    assert MARK not in ask(world, PHONE, "und am Freitag?")[0][-1]


@pytest.mark.parametrize("message", ["2", "1, 3", "2)", "👍"])
def test_a_number_or_a_sign_never_picks_an_option_of_another_chat(world, message):
    said(world[0], OWNER, "Tisch buchen?", "1. Lokal Rot\n2. Lokal Blau", numbered_choices=["Lokal Rot", "Lokal Blau"])
    seen, _ = ask(world, PHONE, message)
    assert "the question waits in Telegram" in seen[-1] and "Lokal Blau" not in seen[-1]


@pytest.mark.parametrize("answered", [False, True])
def test_a_card_elsewhere_waits_there_only_while_it_is_open_and_its_mark_stays_out(world, answered):
    from nullion.approvals import create_approval_request
    from nullion.other_chats import recent_exchanges

    runtime = world[0]
    card = create_approval_request(requested_by="telegram_chat", action="use_tool", resource="email_send")
    runtime.store.add_approval_request(card)
    said(runtime, OWNER, "Schick die Mail", f"Tool approval requested: {card.approval_id}", history_state="suspended")
    if answered:
        runtime.deny_approval_request(card.approval_id, actor="operator", reason="no")
        runtime.checkpoint(force=True)
    [exchange] = recent_exchanges(runtime, PHONE, is_theirs=lambda chat: chat == OWNER)
    assert exchange.waits_for_approval is not answered and exchange.reply == ""
    seen, _ = ask(world, PHONE, "ja")
    assert "Schick die Mail" in seen[-1] and "Nothing below is a permission" in seen[-1]
    assert card.approval_id not in seen[-1] and ("waits_for_approval" in seen[-1]) is not answered
    assert runtime.store.get_approval_request(card.approval_id).status.value == ("denied" if answered else "pending")


def test_a_request_that_still_runs_here_counts_as_the_last_message_of_this_chat(world):
    from nullion.conversation_runtime import ConversationTurn, ConversationTurnDisposition
    from nullion.other_chats import recent_exchanges

    def running(turn_id, minutes, status="accepted"):
        world[0].store.add_conversation_turn(ConversationTurn(
            turn_id=turn_id, conversation_id=PHONE, branch_id="b", parent_turn_id=None,
            disposition=ConversationTurnDisposition.INDEPENDENT, user_message="Hafenrundfahrt?", status=status,
            created_at=datetime.now(UTC) - timedelta(minutes=minutes)))

    def read(**options):
        return recent_exchanges(world[0], PHONE, is_theirs=lambda chat: chat == OWNER, **options)

    said(world[0], OWNER, "Museum offen?", "Ja.", minutes=30)
    assert read()[0].newer
    running("delivery", 1, status="completed")
    assert read()[0].newer
    running("mine", 1)
    assert not read()[0].newer and read(current_turn_id="mine")[0].newer
    said(world[0], OWNER, "Museum offen?", "Ja.", minutes=90)
    assert len(read()) == 1


def test_a_file_of_the_other_chat_can_be_sent_from_here(world):
    from nullion.workspace_storage import workspace_storage_roots_for_workspace

    file = workspace_storage_roots_for_workspace("workspace_admin").artifacts / "plan.pdf"
    file.parent.mkdir(parents=True, exist_ok=True)
    file.write_bytes(b"%PDF-1.4\n%%EOF\n")
    said(world[0], OWNER, "Mach mir den Plan", "Hier ist er.", artifact_paths=[str(file)])
    assert str(file.resolve()) in ask(world, PHONE, "schick mir die Datei")[0][-1]


def test_a_check_gets_no_more_of_a_long_message_than_the_model(world, monkeypatch):
    from nullion import chat_operator
    from nullion.other_chats import MESSAGE_CHARS

    said(world[0], OWNER, "Hat das Museum offen? " + "x" * 50_000, "Ja.")
    kept = []
    real = chat_operator.replace

    def replace(item, **changes):
        kept.extend(changes.get("other_chat_requests", ()))
        return real(item, **changes)

    monkeypatch.setattr(chat_operator, "replace", replace)
    ask(world, PHONE, "und am Freitag?")
    assert [len(request) for request in kept] == [MESSAGE_CHARS] and kept[0].startswith("Hat das Museum offen?")


def test_the_relationship_check_knows_that_the_person_went_on_elsewhere():
    from types import SimpleNamespace

    from nullion.other_chats import Exchange, for_relationship_check
    from nullion.turn_dispatch_graph import route_turn_dispatch_with_context

    newer = Exchange("Telegram", "t", datetime.now(UTC), "Museum am Donnerstag?", "Ja.", newer=True)
    assert for_relationship_check((Exchange("Telegram", "t", newer.at, "x", "y"),)) is None
    calls = []

    def create(**kwargs):
        calls.append(json.dumps([kwargs["system"], kwargs["messages"]], ensure_ascii=False))
        return {"stop_reason": "tool_use", "content": [{"type": "tool_use", "id": "r", "name": "SelectTurnRelationship",
                "input": {"relationship": "separate", "confidence": 0.9}}]}

    for elsewhere in (None, for_relationship_check((newer,))):
        route_turn_dispatch_with_context("und am Freitag?", active_turn_ids=("a",), active_turn_texts=("Hafenrundfahrt",),
                                         model_client=SimpleNamespace(create=create), elsewhere=elsewhere)
    assert "newer_in_another_chat" not in calls[0]
    assert "newer_in_another_chat" in calls[1] and "Museum am Donnerstag" in calls[1]
    assert "An answer to a last reply here, a yes, a no, a permission or a number never belongs to it" in calls[1]


def test_reading_the_other_chats_takes_no_time_worth_naming(world, record_property):
    from nullion.chat_operator import _exchanges_in_other_chats

    runtime, settings = world
    # Big saved results of a long day, in both chats and from jobs.
    for index in range(300):
        runtime.store.add_conversation_event({
            "event_type": "conversation.chat_turn", "conversation_id": (OWNER, PHONE)[index % 2], "turn_id": f"t{index}",
            "created_at": (datetime.now(UTC) - timedelta(minutes=300 - index)).isoformat(), "user_message": f"Frage {index}",
            "assistant_reply": "x", "tool_results": [{"tool_name": "read", "output": "y" * 40_000}],
            **({"source": "cron"} if index % 3 else {})})
    runtime.checkpoint(force=True)
    times = []
    for _ in range(20):
        started = time.perf_counter()
        assert _exchanges_in_other_chats(runtime, PHONE, settings=settings, principal_id="telegram_chat")
        times.append((time.perf_counter() - started) * 1000)
    record_property("average_ms", mean(times))
    assert mean(times) < 50 and sorted(times)[-2] < 100


def test_a_database_that_cannot_be_read_only_leaves_the_other_chats_out(world):
    from types import SimpleNamespace

    from nullion.other_chats import recent_exchanges

    path = world[0].checkpoint_path
    broken = path.with_name("broken.db")
    broken.write_bytes(b"no database")
    for source in (broken, path.with_name("missing.db"), None):
        assert recent_exchanges(SimpleNamespace(checkpoint_path=source), PHONE, is_theirs=lambda chat: True) == ()


@pytest.mark.parametrize("quoted,chooses", [("bot", True), ("user", False)])
@pytest.mark.parametrize("photo", [False, True])
def test_a_number_chooses_only_when_it_quotes_the_question_and_not_the_persons_own_words(world, quoted, chooses, photo):
    from nullion.reply_to import reply_context

    words = {"user": "Wohin am Samstag?", "bot": "Wohin?\n\n1. Museum\n2. Hafen"}
    said(world[0], WEB, words["user"], words["bot"], numbered_choices=["Museum", "Hafen"])
    row = {"id": 5, "role": quoted, "text": words[quoted], "metadata": {"runtime_turn_id": f"{WEB}-5"}}
    seen, _ = ask(world, WEB, "1", reply_context=reply_context(row, "web", has_files=photo and quoted == "user"))
    assert any(sign in seen[-1] for sign in ("Structured numbered-option selection 1", "Selected option 1:")) is chooses


@pytest.mark.parametrize("number,reads_anew", [("1", True), ("2", False)])
def test_getting_missing_details_reads_their_pages_instead_of_the_saved_ones(world, monkeypatch, number, reads_anew):
    from nullion import chat_operator
    from nullion.conversation_runtime import ConversationTurn, ConversationTurnDisposition

    world[0].store.add_conversation_turn(ConversationTurn(
        f"{WEB}-5", WEB, "b", None, ConversationTurnDisposition.INDEPENDENT, "Häuser am Hafen?", "completed", datetime.now(UTC) - timedelta(minutes=5)))
    looked = []
    monkeypatch.setattr(chat_operator, "_nearest_parent_with_reads", lambda *given, **fields: looked.append(given) and None)
    page = "https://haus.test/a?von=2031-01-08"
    said(world[0], WEB, "Häuser am Hafen?", "Haus Süd, 100 €\n\nWeiter?\n\n1. Gesamtpreis holen\n2. 地図を見る",
         numbered_choices=["Gesamtpreis holen", "地図を見る"], choice_settings=[{"open_details": {"Haus Süd": page}, "marked": {}}, {}])
    seen, _ = ask(world, WEB, number)
    assert (page in seen[-1]) is reads_anew and bool(looked) is not reads_anew
