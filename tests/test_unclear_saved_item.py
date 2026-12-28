"""A change to one of several saved jobs asks which one, unless the message, a quote or the exchange before shows it."""
import json
from datetime import UTC, datetime, timedelta

import pytest

TEN = "0 10 * * *"


@pytest.fixture
def chat(tmp_path, monkeypatch):
    """A web chat whose stand-in model tries one change and then shows what it was told."""
    from fastapi.testclient import TestClient
    from nullion import crons
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import build_default_tool_registry, register_cron_tools, register_reminder_tools
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
    from tests.workflow_provider_protocol import turn_relationship_reply, workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_CHAT_STARTUP_WARMUP", "0")
    registry = build_default_tool_registry(workspace_root=tmp_path, allowed_roots=[tmp_path])
    register_cron_tools(registry)
    register_reminder_tools(registry, runtime)

    class Chat:
        attempts, turn = (), 0
        told, offered, answer = "", frozenset(), "56"

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True) or turn_relationship_reply(options, "separate"):
                return reply
            names = {tool["name"] for tool in options.get("tools") or ()}
            if not names or not self.attempts:
                return text(self.answer)
            self.turn += 1
            self.offered = names
            if self.turn == 1:
                tool = self.attempts[0][0]
                return call("request_tool_scope", {"capabilities": ["scheduler_mutate"], "scheduler_action": "mutate",
                    "tool_names": ["list_crons", "list_reminders", tool], "required_tool_names": [tool], "artifact_extensions": []})
            if self.turn - 2 < len(self.attempts):
                name, arguments = self.attempts[self.turn - 2]
                reply = call(name, arguments)
                reply["content"][0]["id"] = f"change-{self.turn}"
                return reply
            self.told = json.dumps(options["messages"], ensure_ascii=False)
            return text("?\n\n1. A\n2. B" if "several_saved_items_fit" in self.told else "ok")

        def say(self, words, *attempts, **more):
            self.attempts, self.turn, self.told = attempts, 0, ""
            return client.post("/api/chat", json={"conversation_id": "web:operator:c", "text": words, **more}).json()

        def job(self, name, schedule):
            return crons.add_cron(name, schedule, name).id

        def schedule(self, job):
            return crons.get_cron(job).schedule

        def remind(self, words, hours=24):
            return runtime.schedule_reminder(chat_id="web:operator", text=words,
                                             due_at=datetime.now(UTC) + timedelta(hours=hours)).task_id

        def waiting(self):
            runtime.refresh_reminders()
            return {row.task_id for row in runtime.store.list_reminders() if row.delivered_at is None}

        def active(self, job):
            return crons.get_cron(job).enabled

    model = Chat()
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        yield model


def change(job, **more):
    return "update_cron", {"id": job, "schedule": TEN, **more}


@pytest.mark.parametrize("words", ["Verschieb das auf 10", "それを10時にして"])
@pytest.mark.parametrize("basis", [None, "previous_exchange", "quoted_message", "unclear"])
def test_two_jobs_and_a_message_that_names_none_ask_first(chat, words, basis):
    poem, fact = chat.job("詩", "0 7 * * *"), chat.job("Weltraum", "0 9 * * *")
    chat.say("7 mal 8")
    reply = chat.say(words, change(fact, **({"identified_by": basis} if basis else {})))
    assert chat.schedule(fact) == "0 9 * * *" and chat.schedule(poem) == "0 7 * * *", reply
    # What the question needs: both candidates with their times.
    assert "several_saved_items_fit" in chat.told and "詩" in chat.told and "Weltraum" in chat.told
    assert "7:00" in chat.told and "9:00" in chat.told


def test_a_refused_change_cannot_be_repeated_under_another_label(chat):
    chat.job("詩", "0 7 * * *")
    fact = chat.job("Weltraum", "0 9 * * *")
    chat.say("それを10時にして", change(fact, identified_by="unclear"), change(fact, identified_by="message"))
    assert chat.schedule(fact) == "0 9 * * *"


@pytest.mark.parametrize("words", ["Das Weltraum-Ding auf 10", "宇宙のを10時にして"])
def test_a_named_job_is_changed_without_a_question(chat, words):
    chat.job("詩", "0 7 * * *")
    fact = chat.job("Weltraum", "0 9 * * *")
    chat.say(words, change(fact, identified_by="message"))
    assert chat.schedule(fact) == TEN


@pytest.mark.parametrize("words", ["Verschieb das auf 10", "それを10時にして"])
def test_the_only_job_is_changed_without_a_question(chat, words):
    only = chat.job("Weltraum", "0 9 * * *")
    chat.say(words, change(only, identified_by="unclear"))
    assert chat.schedule(only) == TEN


def test_a_job_of_the_exchange_just_before_is_known_but_only_until_another_one(chat):
    chat.job("詩", "0 7 * * *")
    fact = chat.job("Weltraum", "0 9 * * *")
    chat.say("Weltraum um 8", ("update_cron", {"id": fact, "schedule": "0 8 * * *", "identified_by": "message"}))
    chat.say("doch 10", change(fact, identified_by="previous_exchange"))
    assert chat.schedule(fact) == TEN
    chat.say("7 mal 8")
    chat.say("doch 11", ("update_cron", {"id": fact, "schedule": "0 11 * * *", "identified_by": "previous_exchange"}))
    assert chat.schedule(fact) == TEN


def test_a_reminder_counts_as_a_candidate(chat):
    fact = chat.job("Weltraum", "0 9 * * *")
    chat.remind("水やり")
    chat.say("それを10時にして", change(fact, identified_by="unclear"))
    assert chat.schedule(fact) == "0 9 * * *" and "水やり" in chat.told


def test_a_paused_job_is_no_candidate(chat):
    from nullion import crons

    crons.toggle_cron(chat.job("詩", "0 7 * * *"), False)
    fact = chat.job("Weltraum", "0 9 * * *")
    chat.say("それを10時にして", change(fact, identified_by="unclear"))
    assert chat.schedule(fact) == TEN


@pytest.mark.parametrize("words", ["Mach das aus", "それを止めて"])
def test_a_list_with_one_job_is_checked_like_that_job(chat, words):
    chat.job("詩", "0 7 * * *")
    fact = chat.job("Weltraum", "0 9 * * *")
    chat.say(words, ("toggle_cron", {"ids": [fact], "enabled": False}))
    assert chat.active(fact) and "several_saved_items_fit" in chat.told


@pytest.mark.parametrize(("name", "words"), [("Weltraum", "Das Weltraum-Ding auf 10"), ("宇宙の豆知識", "宇宙のを10時にして")])
def test_a_wrong_label_is_corrected_when_the_name_stands_in_the_message(chat, name, words):
    chat.job("詩", "0 7 * * *")
    fact = chat.job(name, "0 9 * * *")
    chat.say(words, change(fact, identified_by="previous_exchange"), change(fact, identified_by="message"))
    assert chat.schedule(fact) == TEN


@pytest.mark.parametrize(("name", "question", "words"), [("Weltraum", "Wann kommt Weltraum?", "doch 10"),
                                                         ("宇宙", "宇宙はいつ？", "やっぱり10時")])
def test_a_question_about_one_job_makes_it_known(chat, name, question, words):
    chat.job("詩", "0 7 * * *")
    fact = chat.job(name, "0 9 * * *")
    chat.say(question)
    chat.say(words, change(fact, identified_by="previous_exchange"))
    assert chat.schedule(fact) == TEN


def test_an_exchange_that_named_both_jobs_shows_neither(chat):
    chat.job("Gedicht", "0 7 * * *")
    fact = chat.job("Weltraum", "0 9 * * *")
    chat.say("Wann kommen Gedicht und Weltraum?")
    chat.say("doch 10", change(fact, identified_by="previous_exchange"))
    assert chat.schedule(fact) == "0 9 * * *"


def test_turning_a_job_on_is_compared_with_the_paused_ones(chat):
    from nullion import crons

    chat.job("詩", "0 7 * * *")
    fact, news = chat.job("Weltraum", "0 9 * * *"), chat.job("Nachrichten", "0 6 * * *")
    crons.toggle_cron(fact, False)
    chat.say("wieder an", ("toggle_cron", {"id": fact, "enabled": True, "identified_by": "unclear"}))
    assert chat.active(fact)
    crons.toggle_cron(fact, False)
    crons.toggle_cron(news, False)
    chat.say("7 mal 8")
    chat.say("wieder an", ("toggle_cron", {"id": fact, "enabled": True, "identified_by": "unclear"}))
    assert not chat.active(fact) and "Nachrichten" in chat.told


@pytest.mark.parametrize(("words", "gone"), [("Lösch das", False), ("Die Pflanzen brauch ich nicht mehr", True), ("それ消して", False)])
def test_a_reminder_is_deleted_only_if_the_message_shows_it(chat, words, gone):
    plants, rent = chat.remind("Pflanzen gießen", 30), chat.remind("Miete zahlen", 50)
    chat.say(words, ("delete_reminder", {"task_id": plants, "identified_by": "message"}))
    assert chat.waiting() == ({rent} if gone else {plants, rent})
    assert ("several_saved_items_fit" in chat.told) is not gone


def test_all_reminders_can_be_deleted_together(chat):
    plants, rent = chat.remind("Pflanzen gießen", 30), chat.remind("Miete zahlen", 50)
    chat.say("alle löschen", ("delete_reminder", {"task_id": plants, "identified_by": "all"}),
             ("delete_reminder", {"task_id": rent, "identified_by": "all"}))
    assert not chat.waiting()


@pytest.mark.parametrize("words", ["Weltraum auf 10 und das andere auch", "宇宙を10時、それも"])
def test_a_second_change_in_one_request_is_checked_too(chat, words):
    fact, poem, news = (chat.job(name, "0 9 * * *") for name in ("Weltraum 宇宙", "詩", "Nachrichten"))
    chat.say(words, change(fact, identified_by="message"), change(poem, identified_by="unclear"))
    assert chat.schedule(fact) == TEN and chat.schedule(poem) == chat.schedule(news) == "0 9 * * *"
    assert "several_saved_items_fit" in chat.told


@pytest.mark.parametrize("words", ["Verschieb das auf 10", "それを10時にして"])
def test_a_change_on_a_wrong_claim_names_the_job_and_its_new_time(chat, words):
    """The model's word that the message names the job cannot be checked in every language, so the answer has to show it."""
    chat.job("詩", "0 7 * * *")
    fact = chat.job("Weltraum", "0 9 * * *")
    reply = chat.say(words, change(fact, identified_by="message"))
    assert chat.schedule(fact) == TEN and "Weltraum" in reply["text"] and "10:00" in reply["text"], reply["text"]


def test_a_clock_time_shows_a_reminder():
    from nullion.agent_turn.saved_items import _at_that_time

    items = [{"id": "a", "clock": (18, 30)}, {"id": "b", "clock": (9, 0)}]
    assert _at_that_time(items, "lösch die um 18:30") == ["a"] == _at_that_time(items, "the 6:30 one")
    assert _at_that_time(items, "9時の") == ["b"] and _at_that_time(items, "das") == []


@pytest.mark.parametrize("words", ["Lösch das", "それを消して"])
def test_a_refused_deletion_cannot_be_repeated_as_all(chat, words):
    chat.job("Weltraum", "0 9 * * *")
    plants = chat.remind("Pflanzen gießen")
    chat.say(words, ("delete_reminder", {"task_id": plants, "identified_by": "unclear"}),
             ("delete_reminder", {"task_id": plants, "identified_by": "all"}))
    assert chat.waiting() == {plants}


@pytest.mark.parametrize("basis", ["previous_exchange", "message", "unclear"])
@pytest.mark.parametrize(("names", "question", "answer", "words"), [
    (("Talk with Ana about the lease", "Buy milk"), "how do i cook rice",
     "Rinse it, then simmer with twice as much water for about 15 minutes.", "delete it"),
    (("Mit Ana über den Vertrag sprechen", "Milch kaufen"), "wie koche ich reis",
     "Gieß doppelt so viel Wasser über den Reis und lass ihn 15 Minuten ziehen.", "lösch das")])
def test_ordinary_words_of_the_last_answer_name_no_reminder(chat, basis, names, question, answer, words):
    first, second = chat.remind(names[0], 30), chat.remind(names[1], 50)
    chat.answer = answer
    assert answer.split(",")[0] in chat.say(question)["text"]
    chat.say(words, ("delete_reminder", {"task_id": first, "identified_by": basis}))
    assert chat.waiting() == {first, second} and "several_saved_items_fit" in chat.told


def test_a_reminder_named_fully_in_the_last_answer_is_known(chat):
    lease = chat.remind("Talk with Ana about the lease", 30)
    chat.remind("Buy milk", 50)
    chat.answer = "Next is your talk about the lease with Ana, tomorrow."
    chat.say("whats next")
    chat.say("delete it", ("delete_reminder", {"task_id": lease, "identified_by": "previous_exchange"}))
    assert lease not in chat.waiting()
