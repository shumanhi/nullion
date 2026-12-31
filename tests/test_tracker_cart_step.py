"""What a live tracker puts in the cart after its match: at most once, only as asked, and never silently."""
from dataclasses import replace
from datetime import timedelta
import json
import threading
from uuid import uuid4

import pytest

from nullion import tracker_cart_step
from nullion.live_tracking import LiveTrackerDeletionBusy, LiveTrackerEngine, Observation, utcnow
from nullion.preferences import load_preferences, save_preferences
from nullion.tools import ToolInvocation, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
from tests.test_live_tracking import create, fixture, matcher  # noqa: F401

CHAT = "web:alpha"
ASKED = "Wenn wieder da,  leg 2 Karten in den Warnkorb"
STEP = {"item": "2 Karten, Eintritt vor 3 Uhr", "url": "https://shop.example/karten", "asked_words": "leg 2 Karten in den Warnkorb"}


class Judge:
    """Answers whether the page shows the item in the cart."""

    def __init__(self, status="matched"):
        self.status, self.packets = status, []

    def create(self, **request):
        self.packets.append(json.loads(request["messages"][0]["content"][0]["text"]))
        text = self.packets[-1]["observations"][0]["text"]
        return {"content": [{"type": "text", "text": json.dumps({"status": self.status, "summary": "2 Karten im Warenkorb", "evidence": [
            {"step": 0, "pointer": "/text", "kind": "quote", "value": text[:10]}]})}]}


def page(text="Warenkorb: 2 Karten", url="https://shop.example/warenkorb", *, read_only=False, sent=True, **more):
    return {"captured_documents": [{"main_document_text": text, "source_url": url, "title": "Shop"}], "steps": 2, "execution_audit": {
        "read_only_actions_only": read_only, "page_may_be_submitted": False, "sent_in_background": sent}, **more}


class Shop:
    def __init__(self, f, output=None, status="completed", judge="matched"):
        self.calls, self.opened, self.cleaned, self.alerts = [], [], [], []
        self.output, self.status, self.judge = output or page(), status, Judge(judge)
        self.f = f
        f.registry.register(ToolSpec("browser_run_task", "Use a website", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 600), self.work)
        f.registry.register_cleanup_hook(lambda scope_id=None: self.cleaned.append(scope_id))
        f.registry.get_resumable_resource = lambda group: self
        self.engine = self.new_engine()

    def new_engine(self):
        return LiveTrackerEngine(self.f.store, registry=self.f.registry, runtime_store=self.f.runtime.store,
                                 deliver=self.deliver, model_client=self.judge)

    def deliver(self, job, text, notice_id):
        self.alerts.append(text)
        return True

    def work(self, invocation):
        self.calls.append(invocation)
        # Saved as started before anything happens on the website.
        assert self.f.store.cart_step(self.f.store.list(None)[0]["id"])["state"] == "started"
        return ToolResult(invocation.invocation_id, invocation.tool_name, self.status, self.output)

    def open_for_person(self, invocation, url):
        self.opened.append(url)
        return ToolResult("open", "browser_run_task", "completed", {"opened_for_person": True, "page_url": url})

    def match(self, now=None):
        job, token = self.f.store.claim(4, now=now)
        assert self.f.store.finish(job["id"], token, Observation("matched", "Karten da", match_keys=("a",)), now=now)

    def deliver_all(self, now=None):
        while notice := self.f.store.claim_notice(now=now):
            self.engine._send(notice)

    def run_step(self):
        claimed = tracker_cart_step.claim(self.f.store, utcnow())
        if claimed:
            self.engine._run_cart_step(*claimed)
        self.deliver_all()
        return claimed


def saved_step(state="waiting", request="r1", press=""):
    return {"id": "s-" + request, "state": state, "request_id": request, "host_notice": "shop.example" if state == "needs_yes" else "",
            "item": STEP["item"], "url": STEP["url"], "message": ASKED, "conversation_id": CHAT, "said_in": request, "said_now": True}


@pytest.mark.parametrize("stops", [True, False])
def test_the_alert_goes_first_and_the_step_runs_exactly_once(fixture, stops):  # noqa: F811
    shop = Shop(fixture)
    job = create(fixture, stop_after_match=stops, cart_step=saved_step())
    assert tracker_cart_step.claim(fixture.store, utcnow()) is None
    shop.match()
    assert tracker_cart_step.claim(fixture.store, utcnow()) is None  # The alert is still on its way.
    shop.deliver_all()
    assert len(shop.alerts) == 1 and STEP["item"] in shop.alerts[0] and not shop.calls
    assert shop.run_step()
    [call] = shop.calls
    assert call.arguments["fills_cart"] is True and call.arguments["url"] == STEP["url"] and STEP["item"] in call.arguments["task"]
    assert "_one_cart_press" not in call.flow_context
    # Neither the page's text nor the person's message is an instruction for the website.
    assert not any(text in json.dumps([call.arguments, call.flow_context], ensure_ascii=False) for text in ("Karten da", STEP["asked_words"]))
    assert shop.cleaned == [call.capsule_id] and shop.opened == [STEP["url"]]
    assert len(shop.alerts) == 2 and "2 Karten im Warenkorb" in shop.alerts[1] and "open there now" in shop.alerts[1]
    # A second match, a new window or a restart of Nullion never starts it again.
    if stops:
        fixture.store.resume(job["id"], "workspace_admin")
    fixture.store.update_window(job["id"], "workspace_admin", CHAT, request_key="more", duration_seconds=600)
    row, token = fixture.store.claim(4, now=utcnow() + timedelta(seconds=30))
    fixture.store.finish(row["id"], token, Observation("matched", "Karten da", match_keys=("b",)))
    shop.deliver_all()
    assert shop.run_step() is None and len(shop.calls) == 1 and all(STEP["item"] not in text for text in shop.alerts[2:])


def test_a_crash_after_the_start_ends_unclear_and_is_never_repeated(fixture):  # noqa: F811
    shop = Shop(fixture)
    create(fixture, cart_step=saved_step())
    shop.match()
    shop.deliver_all()
    job, step = tracker_cart_step.claim(fixture.store, utcnow())
    later = utcnow() + timedelta(seconds=tracker_cart_step.STEP_LEASE_SECONDS + 1)
    assert tracker_cart_step.claim(fixture.store, utcnow()) is None and fixture.store.cart_step(job["id"])["state"] == "started"
    assert tracker_cart_step.claim(fixture.store, later) is None
    assert fixture.store.cart_step(job["id"])["state"] == "unclear" and not shop.calls
    # The old run comes back after all. Its late result changes nothing and sends nothing.
    assert tracker_cart_step.finish(fixture.store, step, {"state": "done", "summary": "x"}, later) is False
    shop.deliver_all(later)
    assert len(shop.alerts) == 2 and "can't tell" in shop.alerts[1]


def test_an_alert_that_cannot_be_delivered_holds_the_step_up_only_shortly(fixture):  # noqa: F811
    shop = Shop(fixture)
    create(fixture, cart_step=saved_step())
    shop.match()
    assert tracker_cart_step.claim(fixture.store, utcnow() + timedelta(seconds=5)) is None
    assert tracker_cart_step.claim(fixture.store, utcnow() + timedelta(seconds=tracker_cart_step.ALERT_HEAD_START_SECONDS + 1))


def test_a_restart_long_after_the_match_tells_instead_of_trying(fixture):  # noqa: F811
    shop = Shop(fixture)
    job = create(fixture, cart_step=saved_step())
    shop.match()
    late = utcnow() + timedelta(seconds=tracker_cart_step.START_WITHIN_SECONDS + 1)
    assert tracker_cart_step.claim(fixture.store, late) is None
    assert fixture.store.cart_step(job["id"])["state"] == "not_done"
    shop.deliver_all(late)
    assert any("couldn't start in time" in text for text in shop.alerts) and not shop.calls


def test_stop_delete_and_a_new_condition_hold_a_released_step_back(fixture):  # noqa: F811
    shop = Shop(fixture)
    job = create(fixture, stop_after_match=False, cart_step=saved_step())
    shop.match()
    fixture.store.update_window(job["id"], "workspace_admin", CHAT, request_key="new", matcher=matcher(value=30))
    assert fixture.store.cart_step(job["id"])["state"] == "waiting" and shop.run_step() is None
    row, token = fixture.store.claim(4, now=utcnow() + timedelta(seconds=30))
    fixture.store.finish(row["id"], token, Observation("matched", "Karten da", match_keys=("z",)))
    fixture.store.stop(job["id"], "workspace_admin")
    assert fixture.store.cart_step(job["id"])["state"] == "canceled" and shop.run_step() is None and not shop.calls

    other = create(fixture, request_key="b", cart_step=saved_step(request="r2"))
    shop.match()
    shop.deliver_all()
    _, step = tracker_cart_step.claim(fixture.store, utcnow())
    with pytest.raises(LiveTrackerDeletionBusy):
        fixture.store.delete(other["id"], "workspace_admin")
    tracker_cart_step.finish(fixture.store, step, {"state": "done", "summary": "2 Karten"}, utcnow())
    # Stopping now keeps the message about what is in the cart.
    fixture.store.stop(other["id"], "workspace_admin")
    shop.deliver_all()
    assert "2 Karten" in shop.alerts[-1]
    fixture.store.delete(other["id"], "workspace_admin")
    assert fixture.store.cart_step(other["id"]) is None


@pytest.mark.parametrize("output,status,judge,state,words", [
    (page(), "completed", "matched", "done", "Karten im Warenkorb"),
    (page(press_left_to_person={"controls": []}, sent=False), "completed", "no_match", "not_done", "buy or reserve"),
    (page(press_left_to_person={"controls": []}), "completed", "no_match", "unclear", "buy or reserve"),
    (page(sent=False), "completed", "unknown", "unclear", "can't tell"),
    (page("x" * 20_000, sent=False), "completed", "no_match", "unclear", "can't tell"),
    (page(read_only=True, observations=[{"evidence_kind": "source_blocker", "value": "Ausverkauft"}]), "completed", "no_match",
     "not_done", "Ausverkauft"),
    ({"approval_id": "a"}, "denied", "matched", "not_done", "your approval"),
    ({"reason": "timeout"}, "failed", "matched", "unclear", "stopped before"),
    ({"executed": False}, "failed", "matched", "not_done", "could not start"),
])
def test_only_what_the_page_shows_counts_as_in_the_cart(fixture, output, status, judge, state, words):  # noqa: F811
    shop = Shop(fixture, output, status, judge)
    job = create(fixture, cart_step=saved_step())
    shop.match()
    shop.deliver_all()
    shop.run_step()
    assert fixture.store.cart_step(job["id"])["state"] == state and words in shop.alerts[-1], shop.alerts[-1]
    assert len(shop.calls) == 1 and shop.opened == ([STEP["url"]] if state == "done" else [])


def test_a_long_step_holds_up_no_other_tracker(fixture):  # noqa: F811
    busy, release = threading.Event(), threading.Event()

    class SlowShop(Shop):
        def work(self, invocation):
            self.calls.append(invocation)
            busy.set()
            assert release.wait(20)
            return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", page())

    shop = SlowShop(fixture)
    first = create(fixture, cart_step=saved_step())
    shop.match()
    shop.deliver_all()
    shop.engine.tick()
    try:
        assert busy.wait(20)
        other = create(fixture, request_key="b")
        shop.engine.tick()
        for thread, _ in tuple(shop.engine._running.values()):
            thread.join(20)
        assert fixture.store.get(other["id"])["checks"] == 1 and fixture.store.cart_step(first["id"])["state"] == "started"
    finally:
        worker = shop.engine._cart_steps[first["id"]][0]
        release.set()
        worker.join(20)
    assert fixture.store.cart_step(first["id"])["state"] == "done" and len(shop.calls) == 1


# Setting it up in a chat

@pytest.fixture
def chat(fixture, monkeypatch):  # noqa: F811
    from nullion.live_tracking_tools import register_live_tracker_tools

    register_live_tracker_tools(fixture.registry, runtime_store_getter=lambda: fixture.runtime.store)
    fixture.registry.live_tracker_store_path = fixture.store.path
    monkeypatch.setattr("nullion.chat_store._store", None)  # The history of the test before belongs to another home.
    robots = {}
    monkeypatch.setattr(tracker_cart_step, "robots_text", lambda origin: robots.get(origin, ""))

    def call(tool, arguments, said=ASKED, turn="t1", principal=CHAT, **context):
        # The capsule is new for every run, also when one message runs a second time.
        return fixture.registry.invoke(ToolInvocation("i", tool, principal, arguments, capsule_id=uuid4().hex, flow_context={
            "conversation_id": CHAT, "browser_session_scope": turn, **({"current_user_request": said} if said else {}), **context}))

    def make(**more):
        return call("create_live_tracker", {"name": "Karten", "duration_seconds": 600, "probe": [{"tool_name": "sensor_read", "arguments": {}}],
                                            "matcher": matcher(), "cart_step": STEP}, **more)

    def answers(number, turn, **reply):
        """The person's message as the chat handles it, before any model sees it."""
        from nullion.live_tracking_choices import expiry_choice_reply

        got = expiry_choice_reply(fixture.runtime, prompt=number, conversation_id=CHAT, principal_id=CHAT, reply_context=reply)
        wrote(fixture, turn, number, assistant_reply=got[0] if got else "Ok")
        return got and got[0]

    fixture.runtime.active_tool_registry = fixture.registry
    fixture.call, fixture.make, fixture.robots, fixture.answers = call, make, robots, answers
    return fixture


def wrote(chat, turn, text, **more):
    chat.runtime.store.add_conversation_event({"event_type": "conversation.chat_turn", "conversation_id": CHAT, "turn_id": turn,
                                               "user_message": text, "assistant_reply": "Ok",
                                               "created_at": utcnow().isoformat(), **more})


def test_a_step_needs_the_persons_own_words(chat):
    for bad in (chat.make(said="Sag mir, wenn es wieder Karten gibt"), chat.make(said=None), chat.make(scheduled_task_run=True)):
        assert bad.status == "failed" and not chat.store.list(None), bad
    assert "Sag mir" in chat.make(said="Sag mir, wenn es wieder Karten gibt").error
    made = chat.make()
    assert made.status == "completed" and made.output["cart_step"].items() >= {"state": "waiting", "item": STEP["item"], "url": STEP["url"]}.items()
    assert "only once" in made.output["action_receipt"]["must_say"] and " ".join(ASKED.split()) in made.output["action_receipt"]["must_say"]
    # The words can stand in the message before, when Nullion had to ask for the duration first.
    chat.store.delete(made.output["id"], "workspace_admin")
    wrote(chat, "job", ASKED, source="cron")
    wrote(chat, "card", ASKED, approval_resume=True)
    assert chat.make(said="2", turn="t2").status == "failed"  # Nobody wrote those two.
    wrote(chat, "t0", ASKED)
    assert chat.make(said="2", turn="t2").status == "completed"


def test_a_members_tracker_only_alerts(chat, monkeypatch):
    monkeypatch.setattr("nullion.users.member_principal", lambda principal, **_: "user:nate")
    made = chat.make()
    assert made.status == "failed" and "admin" in made.error and not chat.store.list(None)


@pytest.mark.parametrize("again", ["change", "delete", "another tracker"])
def test_words_that_led_to_a_try_never_start_a_second_one(chat, again):
    shop = Shop(chat)
    ident = chat.make().output["id"]
    wrote(chat, "t1", ASKED)
    shop.match(now=utcnow() + timedelta(minutes=4))
    claimed = tracker_cart_step.claim(chat.store, utcnow() + timedelta(minutes=5))
    shop.engine._run_cart_step(*claimed)
    assert chat.store.cart_step(ident)["state"] == "done"
    if again == "change":
        # The model sends the saved step along with another change. The change is made, the step stays finished.
        changed = chat.call("update_live_tracker", {"id": ident, "interval_seconds": 300, "cart_step": STEP}, said="alle 5 Minuten", turn="t2")
        assert changed.status == "completed" and changed.output["cart_step"]["state"] == "done"
        other = chat.call("update_live_tracker", {"id": ident, "cart_step": {**STEP, "item": "3 Karten"}}, said="alle 5 Minuten", turn="t3")
        assert other.status == "failed" and "already used or withdrawn" in other.error
        asked_again = chat.call("update_live_tracker", {"id": ident, "cart_step": STEP}, said=ASKED, turn="t4")
        assert asked_again.output["cart_step"]["state"] == "waiting"
        return
    if again == "delete":
        chat.store.delete(ident, "workspace_admin")
    assert chat.make(said="nochmal beobachten", turn="t2").status == "failed"
    assert chat.make(said=ASKED, turn="t3").status == "completed"


@pytest.mark.parametrize("robots", ["", "User-agent: *\nDisallow: /"])
def test_a_withdrawn_step_comes_back_only_with_a_new_request(chat, robots):
    chat.robots["https://shop.example"] = robots
    ident = chat.make().output["id"]
    wrote(chat, "t1", ASKED)
    chat.call("update_live_tracker", {"id": ident, "remove_cart_step": True}, said="doch nicht", turn="t2")
    changed = chat.call("update_live_tracker", {"id": ident, "interval_seconds": 300, "cart_step": STEP}, said="alle 5 Minuten", turn="t3")
    assert changed.status == "completed" and changed.output["cart_step"]["state"] == "canceled"
    other = chat.call("update_live_tracker", {"id": ident, "cart_step": {**STEP, "item": "3 Karten"}}, said="alle 5 Minuten", turn="t4")
    assert other.status == "failed" and chat.store.cart_step(ident)["state"] == "canceled"
    again = chat.call("update_live_tracker", {"id": ident, "cart_step": STEP}, turn="t5")
    assert again.output["cart_step"]["state"] == ("needs_yes" if robots else "waiting")


def test_an_address_that_adds_the_item_is_not_opened_again(fixture):  # noqa: F811
    shop = Shop(fixture)
    create(fixture, cart_step={**saved_step(), "url": "https://shop.example/cart/add/7"})
    shop.match()
    shop.deliver_all()
    shop.run_step()
    assert not shop.opened and "couldn't open" in shop.alerts[-1]


@pytest.mark.parametrize("ask_all", [True, False])
def test_a_missing_permission_leaves_no_card_behind(chat, ask_all):
    shop = Shop(chat)
    if ask_all:
        save_preferences(replace(load_preferences(), sentinel_mode="ask_all"))
    made = chat.make()
    ident = made.output["id"]
    assert ("without asking you" in made.output["action_receipt"]["must_say"]) is ask_all
    before = len(chat.runtime.store.list_approval_requests())
    shop.match(now=utcnow() + timedelta(minutes=4))
    shop.engine._run_cart_step(*tracker_cart_step.claim(chat.store, utcnow() + timedelta(minutes=5)))
    assert len(shop.calls) == (0 if ask_all else 1) and chat.store.cart_step(ident)["state"] == ("not_done" if ask_all else "done")
    assert len(chat.runtime.store.list_approval_requests()) == before


def test_stop_ends_a_running_try(fixture):  # noqa: F811
    from nullion.tools import tool_execution_cancelled

    class Stopped(Shop):
        def work(self, invocation):
            assert not tool_execution_cancelled()
            self.f.store.stop(self.f.store.list(None)[0]["id"], "workspace_admin")
            monotonic = tracker_cart_step.time.monotonic
            tracker_cart_step.time = type("T", (), {"monotonic": staticmethod(lambda: monotonic() + 5)})
            assert tool_execution_cancelled()
            return ToolResult(invocation.invocation_id, invocation.tool_name, "failed", {"reason": "cancelled"})

    clock = tracker_cart_step.time
    shop = Stopped(fixture)
    job = create(fixture, cart_step=saved_step())
    shop.match()
    shop.deliver_all()
    try:
        assert shop.run_step()
    finally:
        tracker_cart_step.time = clock
    assert fixture.store.cart_step(job["id"])["state"] == "unclear"


@pytest.mark.parametrize("number,state,press", [("1", "waiting", "yes"), ("2", "waiting", "no"), ("3", "canceled", "")])
def test_a_site_that_wants_no_programs_needs_a_yes(chat, number, state, press):
    chat.robots["https://shop.example"] = "User-agent: *\n\nDisallow: /karten\n"
    made = chat.make()
    ident, question = made.output["id"], made.output["action_receipt"]["must_say"]
    assert made.output["state"] == "active" and made.output["cart_step"]["state"] == "needs_yes"
    assert "shop.example" in question and "3. No, only alert me." in question
    wrote(chat, "t1", ASKED, assistant_reply="Ok\n\n" + question)
    assert chat.answers("4", "t2") is None and chat.store.cart_step(ident)["state"] == "needs_yes"
    wrote(chat, "t1", ASKED, assistant_reply="Ok\n\n" + question)
    told = chat.answers(number, "t4")
    assert told and "Reply" not in told
    assert (chat.store.cart_step(ident)["state"], chat.store.cart_step(ident)["press"]) == (state, press)
    assert chat.store.get(ident)["interval_seconds"] == made.output["interval_seconds"]


def test_only_a_number_right_after_the_question_answers_it(chat):
    made = chat.make()
    ident = made.output["id"]
    assert "Buy tickets" in made.output["action_receipt"]["must_say"] and "saved card" in made.output["action_receipt"]["must_say"]
    wrote(chat, "t1", ASKED, assistant_reply=made.output["action_receipt"]["must_say"])
    # The model has no way to give the answer.
    for name in ("cart_step_confirmed", "buying_button_confirmed", "press"):
        chat.call("update_live_tracker", {"id": ident, "interval_seconds": 300, name: True}, said="alle 5 Minuten", turn="t2")
        assert chat.store.cart_step(ident)["press"] == ""
    wrote(chat, "t2", "alle 5 Minuten")
    assert chat.answers("1", "t3") is None and chat.store.cart_step(ident)["press"] == ""  # Something else was said last.
    assert chat.answers("1", "t4", reply_to_message_id="9", reply_to_text="...", reply_to_turn_id="t2") is None
    # The person quotes their own words, not the question. The phone and the web app know the request of both.
    from nullion.reply_to import reply_context

    own = {"id": 7, "role": "user", "text": ASKED, "metadata": {"phone_request": "t1", "runtime_turn_id": "t1"}}
    for app in ("phone", "web"):
        for files in (False, True):
            assert chat.answers("1", "t4", **reply_context(own, app, has_files=files)) is None
    assert chat.store.cart_step(ident)["press"] == ""
    before = chat.store.get(ident)
    told = chat.answers("1", "t5", reply_to_message_id="8", reply_to_text="...", reply_to_turn_id="t1")
    assert "one button" in told and chat.store.cart_step(ident)["press"] == "yes"
    assert chat.store.get(ident)["next_check_at"] == before["next_check_at"]


def test_a_question_counts_only_if_the_person_saw_it(chat):
    from nullion.response_sanitizer import sanitize_user_visible_reply

    made = chat.make()
    ident, question = made.output["id"], made.output["action_receipt"]["must_say"]
    # An answer that quotes only the first line still gets all of it.
    said = sanitize_user_visible_reply(user_message=ASKED, reply=question.splitlines()[0], tool_results=[made], source="agent")
    assert "2. No, only a cart button." in said
    wrote(chat, "t1", ASKED, assistant_reply="Something went wrong.")
    assert chat.answers("1", "t2") is None and chat.store.cart_step(ident)["press"] == ""
    wrote(chat, "t1", ASKED, assistant_reply=said)
    chat.runtime.store.add_conversation_event({"event_type": "conversation.session_reset", "conversation_id": CHAT,
                                               "created_at": utcnow().isoformat()})
    assert chat.answers("1", "t3") is None  # A fresh chat.
    wrote(chat, "t1", ASKED, assistant_reply=said)
    assert chat.answers("1", "t4") and chat.store.cart_step(ident)["press"] == "yes"


def test_an_ended_tracker_asks_nothing_any_more(chat):
    made = chat.make().output
    other = chat.call("create_live_tracker", {
        "name": "Zweiter", "duration_seconds": 600, "probe": [{"tool_name": "sensor_read", "arguments": {}}],
        "matcher": matcher(value=30), "cart_step": {**STEP, "item": "1 Buch"}}).output
    wrote(chat, "t1", ASKED, assistant_reply=made["action_receipt"]["must_say"])
    assert chat.call("stop_live_tracker", {"id": other["id"]}, turn="t1").status == "completed"
    assert "1 Buch" not in chat.answers("1", "t2")


def test_a_no_is_kept_and_not_asked_again(chat):
    made = chat.make().output
    ident = made["id"]
    wrote(chat, "t1", ASKED, assistant_reply=made["action_receipt"]["must_say"])
    assert "Reply" not in chat.answers("2", "t2") and chat.store.cart_step(ident)["press"] == "no"
    # The model sends the saved step again. It keeps the answer, and nobody is asked twice.
    again = chat.call("update_live_tracker", {"id": ident, "interval_seconds": 300, "cart_step": STEP}, said="alle 5 Minuten", turn="t3")
    assert "Reply" not in again.output["action_receipt"]["must_say"] and chat.store.cart_step(ident)["press"] == "no"
    shop = Shop(chat)
    shop.match(now=utcnow() + timedelta(minutes=6))
    shop.engine._run_cart_step(*tracker_cart_step.claim(chat.store, utcnow() + timedelta(minutes=7)))
    assert "_one_cart_press" not in shop.calls[0].flow_context


def test_two_questions_are_asked_one_after_the_other(chat):
    made = chat.make().output
    first, second = (made["id"], chat.call("create_live_tracker", {
        "name": "Zweiter", "duration_seconds": 600, "probe": [{"tool_name": "sensor_read", "arguments": {}}],
        "matcher": matcher(value=30), "cart_step": {**STEP, "item": "1 Buch"}}).output)
    wrote(chat, "t1", ASKED, assistant_reply=made["action_receipt"]["must_say"] + "\n\n" + second["action_receipt"]["must_say"])
    alone = chat.answers("1", "t2")
    assert alone.count("1. ") == 1 and STEP["item"] in alone and "1 Buch" not in alone
    assert (chat.store.cart_step(first)["press"], chat.store.cart_step(second["id"])["press"]) == ("", "")
    told = chat.answers("1", "t2b")
    assert "1 Buch" in told and "2. No, only a cart button." in told
    assert (chat.store.cart_step(first)["press"], chat.store.cart_step(second["id"])["press"]) == ("yes", "")
    assert chat.answers("2", "t3") and (chat.store.cart_step(first)["press"], chat.store.cart_step(second["id"])["press"]) == ("yes", "no")


@pytest.mark.parametrize("reason,judge,state,words", [
    ("", "no_match", "unclear", "doesn't show the item"), ("nothing_sent", "no_match", "not_done", "nothing was sent"),
    ("nothing_sent", "unknown", "unclear", "doesn't show the item"), ("", "matched", "done", "to get there and paid nothing")])
def test_what_one_press_of_a_buying_button_led_to(chat, reason, judge, state, words):
    shop = Shop(chat, page("Kasse", "https://shop.example/kasse", cart_press={
        "control": "Karten kaufen", "used": True, "reason": reason}), judge=judge)
    made = chat.make().output
    ident = made["id"]
    wrote(chat, "t1", ASKED, assistant_reply=made["action_receipt"]["must_say"])
    assert chat.answers("1", "t2")
    shop.match(now=utcnow() + timedelta(minutes=4))
    shop.engine._run_cart_step(*tracker_cart_step.claim(chat.store, utcnow() + timedelta(minutes=5)))
    [call] = shop.calls
    assert call.flow_context["_one_cart_press"] == {"item": STEP["item"], "url": STEP["url"]}
    assert "_one_cart_press" not in call.arguments and chat.store.cart_step(ident)["state"] == state
    shop.deliver_all()
    assert "Karten kaufen" in shop.alerts[-1] and words in shop.alerts[-1]
    # Another request is another question.
    chat.call("update_live_tracker", {"id": ident, "cart_step": STEP}, turn="t5")
    assert (chat.store.cart_step(ident)["state"], chat.store.cart_step(ident)["press"]) == ("waiting", "")


def test_an_answer_with_only_the_first_line_of_the_question_still_gets_all_of_it(chat):
    from nullion.response_sanitizer import sanitize_user_visible_reply

    chat.robots["https://shop.example"] = "User-agent: *\nDisallow: /"
    made = chat.make()
    question = made.output["action_receipt"]["must_say"]
    said = sanitize_user_visible_reply(user_message=ASKED, reply=question.splitlines()[0], tool_results=[made], source="agent")
    assert question in said
    # An answer that shows it already isn't repeated.
    again = sanitize_user_visible_reply(user_message=ASKED, reply=said, tool_results=[made], source="agent")
    assert again.count(question) == 1


OWN_QUESTION = ("🎟️ The site may block you.\n\nChecks every **5 minutes** now, no ticket so far. Should I try once to add one to the cart?\n\n"
                "1. Yes, try once after alerting me.\n2. No, only alert me.")


@pytest.fixture
def asked(chat):
    """The model asks in its own words, and Nullion shows its question. Returns the answer the person got."""
    from nullion.live_tracking_choices import expiry_choice_reply
    from nullion.response_sanitizer import sanitize_user_visible_reply

    chat.robots["https://shop.example"] = "User-agent: *\nDisallow: /"
    chat.runtime.active_tool_registry = chat.registry
    made = chat.make()
    chat.ident = made.output["id"]
    chat.shown = sanitize_user_visible_reply(user_message=ASKED, reply=OWN_QUESTION, tool_results=[made], source="agent")
    wrote(chat, "t1", ASKED, assistant_reply=chat.shown)

    def says(text, principal=CHAT, **reply):
        got = expiry_choice_reply(chat.runtime, prompt=text, conversation_id=CHAT, principal_id=principal, reply_context=reply)
        return got and got[0]

    chat.says = says
    return chat


def test_only_our_question_has_numbers_and_the_answer_loses_nothing(asked):
    from nullion.markdown_tables import markdown_numbered_groups

    [numbers] = markdown_numbered_groups(asked.shown)[0]
    assert numbers["1"][0].startswith("Yes, try it, also") and asked.shown.count("1. ") == 1
    for words in ("The site may block you.", "no ticket so far", "- Yes, try once after alerting me.", "- No, only alert me."):
        assert words in asked.shown, words


def test_the_model_hears_that_nullion_asks(asked):
    other = asked.call("update_live_tracker", {"id": asked.ident, "interval_seconds": 300}, said="alle 5", turn="t2")
    assert "question" not in other.output["cart_step"]  # This answer doesn't show it.
    changed = asked.call("update_live_tracker", {"id": asked.ident, "cart_step": {**STEP, "item": "3 Karten"}}, turn="t1")
    assert "Don't ask it yourself" in changed.output["cart_step"]["question"]
    asked.call("update_live_tracker", {"id": asked.ident, "cart_step_confirmed": True}, said="ja", turn="t3")
    assert "question" not in asked.call("update_live_tracker", {"id": asked.ident, "interval_seconds": 300}, said="alle 5", turn="t4").output["cart_step"]


def test_no_menu_stands_beside_the_question(chat):
    from nullion.next_steps import menu_below, offer_next_steps

    chat.robots["https://shop.example"] = "User-agent: *\nDisallow: /"
    made = chat.make()
    menu = menu_below({"question": "Continue or stop?", "options": ["Continue", "Stop"]}, "Tracking is on.")
    for answer in ("Tracking is on.", "Tracking is on.\n\n" + made.output["action_receipt"]["must_say"]):
        assert offer_next_steps(answer, menu, [made]) == (answer, ())
    chat.robots.clear()
    plain = chat.call("update_live_tracker", {"id": made.output["id"], "remove_cart_step": True}, said="nein", turn="t2")
    assert offer_next_steps("Tracking is on.", menu, [made, plain])[1] == ("Continue", "Stop")


def test_another_list_of_the_answer_keeps_its_contents_without_numbers(chat):
    from nullion.response_sanitizer import sanitize_user_visible_reply

    chat.robots["https://shop.example"] = "User-agent: *\nDisallow: /"
    shown = sanitize_user_visible_reply(user_message=ASKED, reply="Restaurants:\n\n1. Anna\n2. Berta\n\nTracking is on.",
                                        tool_results=[chat.make()], source="agent")
    assert "- Anna" in shown and "- Berta" in shown and shown.count("1. ") == 1


@pytest.mark.parametrize("number,state", [("1", "waiting"), ("3", "canceled")])
def test_the_number_answers_the_question_at_once(asked, number, state):
    wrote(asked, "job", "Report", assistant_reply="Your report: 3 mails.", source="cron")  # Arrives in between.
    told = asked.says(number)
    assert told and "Reply with a number" not in told and asked.store.cart_step(asked.ident)["state"] == state
    assert asked.store.cart_step(asked.ident)["message"] == " ".join(ASKED.split())
    wrote(asked, "t2", number, assistant_reply=told)
    assert asked.says(number) is None  # Nothing is open any more.


def test_a_number_for_something_else_is_no_yes(asked):
    assert asked.says("4") is None and asked.says("ja") is None
    assert asked.says("1", reply_to_message_id="7", reply_to_text="x", reply_to_turn_id="t0") is None
    assert asked.says("1", principal="user:other") is None
    wrote(asked, "t2", "Wie spät ist es?", assistant_reply="Zehn Uhr.")
    assert asked.says("1") is None and asked.store.cart_step(asked.ident)["state"] == "needs_yes"
    wrote(asked, "", "?", assistant_reply=asked.shown)  # A quote that names no turn is not the turn without a name.
    assert asked.says("1", reply_to_message_id="6", reply_to_text="x", reply_to_own_bot=True) is None
    assert asked.says("1", reply_to_message_id="6", reply_to_text=asked.shown, reply_to_from_bot=True) is None  # Another bot.
    assert asked.says("1", reply_to_message_id="6", reply_to_text=asked.shown.partition("Should I still")[0], reply_to_own_bot=True) is None
    assert asked.store.cart_step(asked.ident)["state"] == "needs_yes"


@pytest.mark.parametrize("quote", ["turn", "text"])
def test_a_quoted_question_can_be_answered_later(asked, quote):
    from nullion.chat_text import render_user_message

    wrote(asked, "t2", "Wie spät ist es?", assistant_reply="Zehn Uhr.")
    context = {"reply_to_turn_id": "t1"} if quote == "turn" else {"reply_to_own_bot": True, "reply_to_text": render_user_message(asked.shown)}
    assert asked.says("1", reply_to_message_id="6", **context) and asked.store.cart_step(asked.ident)["state"] == "waiting"


def test_a_number_after_the_end_of_the_tracker_changes_nothing(asked, monkeypatch):
    from nullion import live_tracking

    monkeypatch.setattr(live_tracking, "utcnow", lambda: utcnow() + timedelta(hours=1))
    assert asked.says("1") is None and asked.store.cart_step(asked.ident)["state"] == "needs_yes"


def test_yes_but_something_else_takes_two_calls(asked):
    other = {"id": asked.ident, "cart_step": {**STEP, "item": "3 Karten", "asked_words": "ja, aber 3"}}
    assert asked.call("update_live_tracker", other, said="ja, aber 3", turn="t2").status == "failed"
    assert asked.call("update_live_tracker", {"id": asked.ident, "remove_cart_step": True}, said="ja, aber 3", turn="t2").status == "completed"
    done = asked.call("update_live_tracker", other, said="ja, aber 3", turn="t2")
    assert done.status == "completed" and (done.output["cart_step"]["item"], done.output["cart_step"]["state"]) == ("3 Karten", "needs_yes")


def test_a_question_that_was_not_shown_cant_be_answered(asked):
    wrote(asked, "t1", ASKED, assistant_reply="Something went wrong.\n\n1. Again\n2. Stop")
    assert asked.says("1") is None and asked.store.cart_step(asked.ident)["state"] == "needs_yes"


def test_two_open_questions_in_one_answer_are_no_yes_to_either(asked):
    other = asked.call("create_live_tracker", {
        "name": "Zweiter", "duration_seconds": 600, "probe": [{"tool_name": "sensor_read", "arguments": {}}],
        "matcher": matcher(value=30), "cart_step": {**STEP, "item": "1 Buch"}}).output
    wrote(asked, "t1", ASKED, assistant_reply=asked.shown + "\n\n" + other["action_receipt"]["must_say"])
    assert "One question at a time" in asked.says("1")
    assert {asked.store.cart_step(ident)["state"] for ident in (asked.ident, other["id"])} == {"needs_yes"}


@pytest.mark.parametrize("said,words,item", [("ja klar, mach das", "ja klar", STEP["item"]), ("sí", "sí", "eine Karte, anders beschrieben")])
def test_a_yes_in_words_counts_also_when_the_model_sends_the_step_again(asked, said, words, item):
    again = {"id": asked.ident, "cart_step": {**STEP, "item": item, "asked_words": words}, "cart_step_confirmed": True}
    done = asked.call("update_live_tracker", again, said=said, turn="t2")
    assert done.status == "completed" and (done.output["cart_step"]["state"], done.output["cart_step"]["item"]) == ("waiting", STEP["item"])
    # Words never allow the press of a buying button. That is asked by number.
    assert "2. No, only a cart button." in done.output["action_receipt"]["must_say"] and asked.store.cart_step(asked.ident)["press"] == ""


def test_a_yes_that_the_model_forgets_to_mark_does_not_ask_again(asked):
    again = {"id": asked.ident, "cart_step": {**STEP, "asked_words": "ja klar"}}
    refused = asked.call("update_live_tracker", again, said="ja klar", turn="t2")
    assert refused.status == "failed" and "cart_step_confirmed=true" in refused.error
    assert asked.store.cart_step(asked.ident)["message"] == " ".join(ASKED.split())
    done = asked.call("update_live_tracker", {"id": asked.ident, "cart_step_confirmed": True}, said="ja klar", turn="t2")
    assert done.output["cart_step"]["state"] == "waiting"


def test_a_change_of_something_else_keeps_the_open_question(asked):
    changed = asked.call("update_live_tracker", {"id": asked.ident, "interval_seconds": 300, "cart_step": STEP}, said="alle 5 Minuten", turn="t2")
    assert changed.status == "completed" and changed.output["cart_step"]["state"] == "needs_yes"


def test_a_yes_never_reaches_another_page(asked):
    asked.robots["https://other.example"] = "User-agent: *\nDisallow: /"
    other = {**STEP, "url": "https://other.example/x", "asked_words": "ja, aber dort"}
    done = asked.call("update_live_tracker", {"id": asked.ident, "cart_step": other, "cart_step_confirmed": True}, said="ja, aber dort", turn="t2")
    assert done.status == "completed" and done.output["cart_step"]["state"] == "needs_yes" and done.output["cart_step"]["url"] == other["url"]


@pytest.mark.parametrize("number", ["2", "2.", "1)", "#1", "👍"])
def test_a_number_never_replaces_the_step_it_answers(asked, number):
    """The person's number reached the model after another question in between."""
    wrote(asked, "t2", "1", assistant_reply="Which list?\n\n1. The first\n2. The second")
    again = {"id": asked.ident, "cart_step": {**STEP, "asked_words": number}, "cart_step_confirmed": True}
    refused = asked.call("update_live_tracker", again, said=number, turn="t3")
    assert refused.status == "failed" and "without cart_step" in refused.error
    assert asked.store.cart_step(asked.ident)["message"] == " ".join(ASKED.split())
    # Alone the yes counts just as little, because the last answer asked something else. The person is asked now.
    shown = asked.call("update_live_tracker", {"id": asked.ident, "cart_step_confirmed": True}, said=number, turn="t3")
    assert shown.output["cart_step"]["state"] == "needs_yes" and "1. Yes" in shown.output["action_receipt"]["must_say"]


def test_a_yes_that_only_the_model_sees_is_none(asked):
    alone = {"id": asked.ident, "cart_step_confirmed": True}
    both = asked.call("update_live_tracker", {**alone, "remove_cart_step": True}, said="ja", turn="t2")
    assert both.status == "failed" and asked.store.cart_step(asked.ident)["state"] == "needs_yes"
    assert asked.call("update_live_tracker", alone, turn="t1").output["cart_step"]["state"] == "needs_yes"  # The same message.
    wrote(asked, "t1", ASKED, assistant_reply="Tracking is on.")  # The question was not shown.
    assert asked.call("update_live_tracker", alone, said="ja", turn="t2").output["cart_step"]["state"] == "needs_yes"
    wrote(asked, "t1", ASKED, assistant_reply=asked.shown)
    assert asked.call("update_live_tracker", alone, said="ja", turn="t2").output["cart_step"]["state"] == "waiting"


@pytest.mark.parametrize("newer", ["card", "notice", "plain notice"])
def test_a_bare_number_below_something_newer_belongs_to_that(asked, newer):
    from nullion.approvals import create_approval_request
    from nullion.chat_store import get_chat_store

    if newer == "card":
        asked.runtime.store.add_approval_request(create_approval_request(
            requested_by=CHAT, action="use_tool", resource="calendar_create", context={"conversation_id": CHAT}))
    else:
        get_chat_store().save_message(CHAT, "bot", "Update\n\n1. Allow once\n2. Deny" if newer == "notice" else "The report is ready.",
                                      channel="web", channel_label="Web")
    get_chat_store().save_message(CHAT, "bot", asked.shown + "\n\n3 s", channel="web", channel_label="Web")  # The answer itself.
    told = asked.says("1")
    assert (told is None, asked.store.cart_step(asked.ident)["state"]) == ((True, "needs_yes") if newer != "plain notice" else (False, "waiting"))


@pytest.mark.parametrize("said", ["1", "ja"])
@pytest.mark.parametrize("newer", ["card", "notice"])
def test_a_yes_below_something_newer_doesnt_count_through_the_model_either(asked, newer, said):
    from nullion.approvals import create_approval_request
    from nullion.chat_store import get_chat_store

    if newer == "card":
        asked.runtime.store.add_approval_request(create_approval_request(
            requested_by=CHAT, action="use_tool", resource="calendar_create", context={"conversation_id": CHAT}))
    else:
        get_chat_store().save_message(CHAT, "bot", "Update\n\n1. Allow once\n2. Deny", channel="web", channel_label="Web")
    assert asked.says(said) is None
    again = asked.call("update_live_tracker", {"id": asked.ident, "cart_step_confirmed": True}, said=said, turn="t2")
    question = again.output["action_receipt"]["must_say"]
    assert again.output["cart_step"]["state"] == "needs_yes" and "1. Yes" in question
    # Now the question is the newest, so its next answer counts.
    wrote(asked, "t2", said, assistant_reply="Ok\n\n" + question, created_at=(utcnow() + timedelta(seconds=2)).isoformat())
    assert asked.says("1") and asked.store.cart_step(asked.ident)["state"] == "waiting"


def test_a_model_that_adds_a_yes_to_the_request_itself_still_asks(chat):
    chat.robots["https://shop.example"] = "User-agent: *\nDisallow: /"
    ident = create(chat, name="Karten")["id"]
    made = chat.call("update_live_tracker", {"id": ident, "cart_step": STEP, "cart_step_confirmed": True})
    assert made.output["cart_step"]["state"] == "needs_yes" and "1. Yes" in made.output["action_receipt"]["must_say"]
    wrote(chat, "t1", ASKED, assistant_reply="Ok")
    # Said about something else, and nobody saw the question.
    later = chat.call("update_live_tracker", {"id": ident, "interval_seconds": 300, "cart_step": STEP, "cart_step_confirmed": True},
                      said="alle 5 Minuten", turn="t2")
    assert later.status == "completed" and later.output["cart_step"]["state"] == "needs_yes"


def test_a_match_before_the_yes_only_alerts(chat):
    chat.robots["https://shop.example"] = "User-agent: *\nDisallow: /"
    shop = Shop(chat)
    ident = chat.make().output["id"]
    shop.match()
    shop.deliver_all()
    assert shop.run_step() is None and "didn't have your yes" in shop.alerts[0]
    assert chat.store.cart_step(ident)["state"] == "canceled"


def test_a_running_tracker_gets_a_step_and_loses_it_again(chat):
    job = create(chat, stop_after_match=False, name="Karten")
    shop = Shop(chat)
    shop.match()
    shop.deliver_all()
    added = chat.call("update_live_tracker", {"id": job["id"], "cart_step": STEP}, turn="t2")
    assert added.output["cart_step"]["state"] == "waiting"
    # It is available right now, and that was reported before the step existed. It still counts for the step.
    shop.match()
    shop.deliver_all()
    assert shop.run_step() and len(shop.calls) == 1
    chat.call("update_live_tracker", {"id": job["id"], "cart_step": {**STEP, "item": "1 Karte"}}, turn="t3")
    removed = chat.call("update_live_tracker", {"id": job["id"], "remove_cart_step": True}, turn="t4")
    assert "Nothing is put in the cart" in removed.output["message"] and chat.store.cart_step(job["id"])["state"] == "canceled"


def test_a_condition_that_is_met_already_still_does_the_step(chat):
    prepared = {"prepared_observations": {json.dumps({"tool_name": "sensor_read", "arguments": {}}, sort_keys=True): {"reading": 23}}}
    arguments = {"name": "Karten", "duration_seconds": 600, "probe": [{"tool_name": "sensor_read", "arguments": {}}],
                 "matcher": matcher(), "stop_after_match": True}
    assert chat.call("create_live_tracker", arguments, **prepared).output["state"] == "already_met"
    assert chat.call("create_live_tracker", {**arguments, "cart_step": STEP}, turn="t2", **prepared).output["state"] == "active"


def test_robots_rules_go_on_after_an_empty_line():
    rules = "User-agent: Other\nDisallow: /\n\nUser-agent: *\n\n# boxes\nDisallow: /widget # no programs\n"
    assert not tracker_cart_step.robots_allow(rules, "https://a.example/widget/1")
    assert tracker_cart_step.robots_allow(rules, "https://a.example/events/1") and tracker_cart_step.robots_allow("", "https://a.example/")
