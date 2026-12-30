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


def saved_step(state="waiting", request="r1"):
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
    robots = {}
    monkeypatch.setattr(tracker_cart_step, "robots_text", lambda origin: robots.get(origin, ""))

    def call(tool, arguments, said=ASKED, turn="t1", principal=CHAT, **context):
        # The capsule is new for every run, also when one message runs a second time.
        return fixture.registry.invoke(ToolInvocation("i", tool, principal, arguments, capsule_id=uuid4().hex, flow_context={
            "conversation_id": CHAT, "browser_session_scope": turn, **({"current_user_request": said} if said else {}), **context}))

    def make(**more):
        return call("create_live_tracker", {"name": "Karten", "duration_seconds": 600, "probe": [{"tool_name": "sensor_read", "arguments": {}}],
                                            "matcher": matcher(), "cart_step": STEP}, **more)

    fixture.call, fixture.make, fixture.robots = call, make, robots
    return fixture


def wrote(chat, turn, text, **more):
    chat.runtime.store.add_conversation_event({"event_type": "conversation.chat_turn", "conversation_id": CHAT, "turn_id": turn,
                                               "user_message": text, "assistant_reply": "Ok", **more})


def test_a_step_needs_the_persons_own_words(chat):
    for bad in (chat.make(said="Sag mir, wenn es wieder Karten gibt"), chat.make(said=None), chat.make(scheduled_task_run=True)):
        assert bad.status == "failed" and not chat.store.list(None), bad
    assert "Sag mir" in chat.make(said="Sag mir, wenn es wieder Karten gibt").error
    made = chat.make()
    assert made.status == "completed" and made.output["cart_step"] == {"state": "waiting", "item": STEP["item"], "url": STEP["url"]}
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


def test_a_site_that_wants_no_programs_needs_a_later_yes(chat):
    chat.robots["https://shop.example"] = "User-agent: *\n\nDisallow: /karten\n"
    made = chat.make()
    ident, question = made.output["id"], made.output["action_receipt"]["must_say"]
    assert made.output["state"] == "active" and made.output["cart_step"]["state"] == "needs_yes"
    assert "shop.example" in question and "1. " in question and "2. " in question
    yes = {"id": ident, "cart_step_confirmed": True}
    assert chat.call("update_live_tracker", yes).status == "failed"  # The model can't say yes in the same turn.
    assert chat.call("update_live_tracker", yes, said=None, turn="t2").status == "failed"
    assert chat.store.cart_step(ident)["state"] == "needs_yes"
    confirmed = chat.call("update_live_tracker", yes, said="1", turn="t2")
    assert confirmed.output["cart_step"]["state"] == "waiting" and confirmed.output["interval_seconds"] == made.output["interval_seconds"]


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
