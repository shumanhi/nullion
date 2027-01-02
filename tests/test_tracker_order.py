"""What a tracker put in the cart is ordered only after the person's own 1 below the final price, and only once."""
from datetime import timedelta
import json
from types import SimpleNamespace

import pytest

from nullion import tracker_cart_step, tracker_order
from nullion.chat_store import get_chat_store
from nullion.live_tracking import LiveTrackerEngine, LiveTrackerStore, Observation, utcnow
from nullion.live_tracking_choices import expiry_choice_reply
from nullion.live_tracking_tools import register_live_tracker_tools
from nullion.runtime import bootstrap_persistent_runtime
from nullion.tools import ToolInvocation, ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

CHAT = "web:alpha"
ASKED = "Sobald es Karten gibt, 2 in den Warenkorb und kaufen"
STEP = {"item": "2 Karten Abendkonzert", "url": "https://shop.example/konzert", "asked_words": "2 in den Warenkorb", "offer_purchase": True}
PLACES = ["Abendkonzert", "2 ×", "52,00 €", "Gebühr", "4,50 €", "Gesamt 108,50 €", "Tickets an a@b.example", "Visa 4242 4242 4242 4242"]
CITED = {"item": 0, "number": 1, "price_each": 2, "cost": 4, "total": 5, "address": 6, "payment": 7}


class Model:
    """Answers as told: first about the cart, then about the last page, then about the page after the order."""
    model = "fixture"

    def __init__(self):
        self.cited, self.confirmed, self.asked = dict(CITED), True, []
        self.unclear, self.terms, self.quotes = [], True, {}

    def create(self, *, messages, **_):
        [seen] = json.loads(messages[0]["content"][0]["text"])["observations"]
        self.asked.append(seen)
        if "item" in seen or "links" in seen:  # One thing the person doesn't want, or the box of the shop.
            said = json.dumps(messages, ensure_ascii=False)
            # It looks only at what is named as selected, like a model that overlooks the rest.
            clear = self.terms if "links" in seen else not any(word in said for word in self.unclear) and not any(
                word in " ".join(seen["selected"]) for word in ("versicherung", "Geschenk"))
            answer = {"status": "matched", "summary": "ok", "evidence": [
                {"step": 0, "pointer": "/text" if "links" in seen else "/item", "kind": "quote", "value": seen.get("text") or seen["item"]}]
            } if clear else {"status": "no_match"}
        elif "places" in seen:
            rows = [{"step": 0, "pointer": f"/places/{at}/text", "kind": "quote", "value": self.quotes.get(at, seen["places"][at]["text"]), "role": role}
                    for role, places in self.cited.items() for at in (places if isinstance(places, list) else [places])]
            answer = {"status": "matched", "summary": "ok", "evidence": rows} if rows else {"status": "no_match"}
        elif "Danke" in seen["text"] and not self.confirmed:
            answer = {"status": "no_match"}
        else:
            answer = {"status": "matched", "summary": seen["text"], "evidence": [
                {"step": 0, "pointer": "/text", "kind": "quote", "value": seen["text"]}]}
        return {"content": [{"type": "text", "text": json.dumps(answer)}]}


class Browser:
    def __init__(self):
        self.last_page = "https://shop.example/kasse"
        self.places, self.extra = [{"place": f"p{at}", "text": text} for at, text in enumerate(PLACES)], {}
        self.after = {"pressed": True, "certain": True, "other_tab": False,
                      "page": {"page_url": "https://shop.example/danke", "title": "", "text": "Danke! Bestellung 77"}}
        self.visits, self.placed, self.closed = [], [], []

    def visit(self, call):
        self.visits.append(call)
        return ToolResult(call.invocation_id, call.tool_name, "completed", {"captured_documents": [
            {"title": "", "source_url": "https://shop.example/korb" if call.arguments.get("fills_cart") else self.last_page,
             "main_document_text": "2 Karten im Warenkorb"}]})

    def open_for_person(self, call, url):
        return ToolResult("o", "browser_run_task", "completed", {})

    def prepare_order(self, call, url):
        assert "_order_press" not in call.flow_context
        return ToolResult("p", "browser_run_task", "completed", {
            "order_tab": "tab1", "page_url": url, "places": self.places, "button": {"why": "says_so", "control": "Jetzt kaufen", "amounts": []},
            "boxes": [], "choices": [], "payment_field_empty": False, **self.extra})

    def place_order(self, call, tab, shown, box, whole=False):
        assert call.flow_context["_order_press"] == {"tab": tab}
        self.placed.append((tab, shown, box))
        self.whole = whole
        if isinstance(self.after, Exception):
            raise self.after
        return ToolResult("x", "browser_run_task", "completed" if self.after["pressed"] else "failed", self.after)

    def close_order(self, tab):
        self.closed.append(tab)


@pytest.fixture
def shop(tmp_path, monkeypatch):
    return build(tmp_path, monkeypatch)


def build(tmp_path, monkeypatch):
    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "home"))
    monkeypatch.setattr(tracker_cart_step, "robots_text", lambda origin: "")
    monkeypatch.setattr(tracker_order, "PROCESS", "this")
    monkeypatch.setattr(tracker_order, "STARTED", utcnow() - timedelta(hours=1))
    monkeypatch.setattr("nullion.chat_store._store", None)
    f = SimpleNamespace(browser=Browser(), model=Model(), sent=[], runtime=bootstrap_persistent_runtime(tmp_path / "runtime.db"))
    f.store, registry = LiveTrackerStore(tmp_path / "runtime.db"), ToolRegistry()
    read = lambda call: ToolResult(call.invocation_id, call.tool_name, "completed", {"open": 23})  # noqa: E731
    registry.register(ToolSpec("stock_read", "Stock", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5), read)
    registry.register(ToolSpec("browser_run_task", "Site", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 600), f.browser.visit)
    registry.get_resumable_resource = lambda group: f.browser
    register_live_tracker_tools(registry, runtime_store_getter=lambda: f.runtime.store)
    registry.live_tracker_store_path, f.runtime.active_tool_registry = f.store.path, registry

    def deliver(job, text, notice_id):
        f.sent.append(text)
        get_chat_store().save_message(CHAT, "bot", text, channel="web", channel_label="Web",
                                      metadata={"source": "live_tracker", "live_notice_id": notice_id})
        return True

    f.engine = LiveTrackerEngine(f.store, registry=registry, runtime_store=f.runtime.store, deliver=deliver, model_client=f.model)

    def call(tool, arguments, said=ASKED, turn="t1"):
        return registry.invoke(ToolInvocation(turn, tool, CHAT, arguments, capsule_id=turn, flow_context={
            "conversation_id": CHAT, "browser_session_scope": turn, "current_user_request": said}))

    def deliver_all(now=None):
        while notice := f.store.claim_notice(now):
            f.engine._send(notice)

    def work(now=None):
        """The next part of an order, as the engine does it."""
        if claimed := tracker_order.claim(f.store, now or utcnow()):
            f.engine._orders[claimed[0]["id"]] = (None, claimed[1])
            f.engine._run_order(*claimed)
        deliver_all(now)
        return claimed

    def says(text, turn="t9", principal=CHAT, later=0, sent=None, **reply):
        clock = utcnow() + timedelta(seconds=later)
        monkeypatch.setattr("nullion.live_tracking.utcnow", lambda: clock)
        got = expiry_choice_reply(f.runtime, prompt=text, conversation_id=CHAT, principal_id=principal, reply_context=reply,
                                  came_at=clock if sent is None else utcnow() + timedelta(seconds=sent))
        monkeypatch.setattr("nullion.live_tracking.utcnow", utcnow)
        f.runtime.store.add_conversation_event({
            "event_type": "conversation.chat_turn", "conversation_id": CHAT, "turn_id": turn, "user_message": text,
            "assistant_reply": got[0] if got else "Ok", "created_at": clock.isoformat()})
        return got and got[0]

    def offer(step=STEP, before=lambda made: None):
        made = call("create_live_tracker", {
            "name": "Konzert", "duration_seconds": 3600, "stop_after_match": True, "probe": [{"tool_name": "stock_read", "arguments": {}}],
            "matcher": {"kind": "structured", "summary": "Karten da", "conditions": [
                {"step": 0, "pointer": "/open", "op": "greater_than", "value": 20, "label": "Karten"}]}, "cart_step": step})
        assert made.status == "completed", made
        f.ident = made.output["id"]
        before(made)
        job, token = f.store.claim(1, now=utcnow() + timedelta(minutes=4))
        assert f.store.finish(job["id"], token, Observation("matched", "Karten da", match_keys=("a",)))
        deliver_all()
        f.engine._run_cart_step(*tracker_cart_step.claim(f.store, utcnow() + timedelta(minutes=1)))
        deliver_all()
        work()
        return made.output["action_receipt"]["must_say"]

    def limits(answer="1", **more):
        """Everything up to the last page, after the person answered the question about their limits."""
        def ask_and_answer(made):
            f.question = made.output["action_receipt"]["must_say"]
            f.runtime.store.add_conversation_event({
                "event_type": "conversation.chat_turn", "conversation_id": CHAT, "turn_id": "t1", "user_message": ASKED,
                "assistant_reply": f.question, "created_at": (utcnow() - timedelta(minutes=1)).isoformat()})
            if answer:
                f.told = says(answer, turn="t2")
        return offer({**STEP, "buy_limits": {"count": 2, "max_total": "110 EUR", "not_to_buy": ["VIP", "Parkplatz"], **more}}, ask_and_answer)

    def state():
        with f.store.connection() as db:
            return tracker_order.get(db, f.ident)["state"]

    f.call, f.work, f.says, f.offer, f.limits, f.state, f.deliver_all = call, work, says, offer, limits, state, deliver_all
    return f


def test_the_card_shows_the_final_price_and_one_1_orders_once(shop):
    set_up = shop.offer()
    assert tracker_order.WITH_THE_CART in set_up
    alert, cart, card = shop.sent
    assert "Reply with a number" not in alert and "final price" in cart
    assert "108,50 €" in card and "1. Buy now" in card and "a@b.example" in card and "4242 4242 4242" not in card
    assert shop.browser.visits[1].arguments["url"] == "https://shop.example/korb" and not shop.browser.placed
    assert shop.work() is None and shop.state() == "offered"
    assert "then order" in shop.says("1", later=30) and not shop.browser.placed
    assert shop.work()
    [(tab, shown, box)] = shop.browser.placed
    assert tab == "tab1" and box is None and {"place": "p5", "text": "Gesamt 108,50 €"} in shown and len(shown) == len(CITED)
    assert shop.state() == "bought" and "Bestellung 77" in shop.sent[-1] and "108,50 €" in shop.sent[-1]
    # The same 1 again, also as a reply to the card, orders nothing.
    assert "already ordered" in shop.says("1", turn="t10", later=60, reply_to_message_id="1", reply_to_own_bot=True, reply_to_text=card)
    assert shop.work() is None and len(shop.browser.placed) == 1


def test_without_the_wish_to_buy_there_is_no_offer(shop):
    said = shop.offer({**STEP, "offer_purchase": False})
    assert tracker_order.WITH_THE_CART not in said and len(shop.browser.visits) == 1 and "Continue until" in shop.sent[0]


def test_a_number_that_may_mean_something_else_shows_the_card_again(shop):
    shop.offer()
    card = shop.sent[-1]
    assert shop.says("1", later=1) == card and shop.state() == "offered"  # It crossed the card.
    assert "then order" in shop.says("1", turn="t10", later=20) and shop.state() == "chosen"


def test_a_number_after_another_message_or_from_someone_else_is_no_yes(shop):
    shop.offer()
    card = shop.sent[-1]
    assert shop.says("wie spät ist es", later=10) is None
    assert shop.says("1", turn="t10", later=20) is None and shop.state() == "offered"
    assert shop.says("1", turn="t11", principal="user:nate", later=30, reply_to_message_id="1", reply_to_own_bot=True, reply_to_text=card) is None
    assert shop.says("1", turn="t12", later=40, reply_to_message_id="1", reply_to_own_bot=True, reply_to_text="something") is None and shop.state() == "offered"
    # Chat apps drop the layout of a quoted message.
    assert shop.says("1", turn="t13", later=50, reply_to_message_id="1", reply_to_own_bot=True, reply_to_text=card.replace("*", "").replace("\n\n", "\n"))
    assert shop.state() == "chosen"


def test_an_open_question_of_another_tracker_goes_first(shop):
    shop.offer()
    with shop.store.connection() as db:
        db.execute("INSERT INTO live_tracker_choices(id,tracker_id,conversation_id,workspace_id,notice_id,text,valid_until) VALUES "
                   "('c','other',?,'workspace_admin','n','x',?)", (CHAT, (utcnow() + timedelta(hours=3)).isoformat()))
    assert shop.says("1", later=30) == shop.sent[-1] and shop.state() == "offered"


@pytest.mark.parametrize("end", ["no", "stop", "late", "restart", "slow"])
def test_what_ends_an_offer_orders_nothing(shop, monkeypatch, end):
    shop.offer()
    if end == "no":
        assert "order nothing" in shop.says("2", later=30)
    elif end == "stop":
        assert shop.call("stop_live_tracker", {"id": shop.ident}, "stop", "t5").status == "completed"
    elif end == "late":
        assert shop.says("1", later=700) is None
        assert shop.work(utcnow() + timedelta(seconds=700)) is None
    elif end == "restart":
        monkeypatch.setattr(tracker_order, "PROCESS", "next")
        assert shop.work() is None and "restarted" in shop.sent[-1]
    else:
        assert shop.says("1", later=30)
        assert shop.work(utcnow() + timedelta(seconds=200)) is None and "couldn't start in time" in shop.sent[-1]
    assert shop.state() in {"declined", "void", "expired", "not_bought"} and shop.work() is None and not shop.browser.placed
    if end != "stop":
        assert "ordered nothing" in shop.says("1", turn="t20", later=800, reply_to_message_id="1", reply_to_own_bot=True, reply_to_text=shop.sent[2])
    assert tracker_order.settled_tabs(shop.store, shop.engine._order_tabs) == shop.engine._order_tabs


def test_a_changed_page_orders_nothing_and_says_what_changed(shop):
    shop.offer()
    shop.browser.after = {"pressed": False, "reason": "changed", "changed": [{"place": "p5", "was": "Gesamt 108,50 €", "now": "Gesamt 118,50 €"}]}
    assert shop.says("1", later=30) and shop.work() and shop.state() == "not_bought"
    assert "118,50 €" in shop.sent[-1] and "Nothing was ordered" in shop.sent[-1]


def test_another_choice_on_the_page_orders_nothing(shop):
    shop.offer()
    shop.browser.after = {"pressed": False, "reason": "choice_changed", "changed": []}
    assert shop.says("1", later=30) and shop.work() and shop.state() == "not_bought"
    assert "Another address" in shop.sent[-1] and "Nothing was ordered" in shop.sent[-1]


def test_a_choice_that_isnt_selected_never_reaches_the_card(shop):
    shop.browser.places = [{"place": "x", "text": "Amex 1881", "chosen": False}, *shop.browser.places]
    shop.offer()
    assert "Amex" not in json.dumps(shop.model.asked) and "4242" in shop.sent[-1] and "“Jetzt kaufen”" in shop.sent[-1]
    assert shop.says("1", later=30) and shop.work() and {"place": "p7", "text": PLACES[7]} in shop.browser.placed[0][1]


@pytest.mark.parametrize("after,words", [
    (RuntimeError("cut off"), "can't tell"),
    ({"pressed": True, "certain": False, "page": None}, "can't tell"),
    ({"pressed": True, "other_tab": False, "page": {"page_url": "https://pay.example/3ds", "text": "Danke"}}, "open, unpaid order"),
    ({"pressed": True, "other_tab": False, "page": {"page_url": "https://shop.example/x", "text": "Danke, wirklich bestellen?"}}, "one more step"),
    ({"pressed": True, "certain": True, "asked": ["Wirklich bestellen?"], "page": {"page_url": "https://shop.example/x", "text": "Danke"}},
     "“Wirklich bestellen?”, and I didn't agree"),
    ({"pressed": True, "certain": False, "other_site": True, "page": None}, "open, unpaid order"),
])
def test_after_the_press_nothing_is_tried_again(shop, after, words):
    shop.offer()
    shop.browser.after, shop.model.confirmed = after, False
    assert shop.says("1", later=30) and shop.work() and shop.state() == "unclear" and words in shop.sent[-1]
    assert "check your orders" in shop.sent[-1] and shop.work() is None and len(shop.browser.placed) == 1


def test_a_crash_during_the_order_is_told_and_not_repeated(shop):
    shop.offer()
    assert shop.says("1", later=30) and tracker_order.claim(shop.store, utcnow())
    assert shop.work(utcnow() + timedelta(seconds=300)) is None and shop.state() == "unclear" and "check your orders" in shop.sent[-1]


@pytest.mark.parametrize("change", [
    {"last_page": ""}, {"last_page": "https://pay.example/kasse"},
    {"payment_field_empty": None}, {"payment_field_empty": True}, {"truncated": True},
    {"boxes": [{"place": "b1", "text": "AGB", "links": [], "required": True, "checked": False},
               {"place": "b2", "text": "Alter", "links": [], "required": True, "checked": False}]},
    {"cited": {}}, {"cited": {"item": 0}}, {"cited": {"total": 5}}, {"cited": {"item": 0, "total": 0}},
    {"cited": {**CITED, "total": 2}},  # Less than its parts.
])
def test_without_a_proven_total_there_is_no_card(shop, change):
    if "last_page" in change:
        shop.browser.last_page = change["last_page"]
    elif "cited" in change:
        shop.model.cited = change["cited"]
    else:
        shop.browser.extra = change
    shop.offer()
    assert shop.state() == "void" and "finish the order yourself" in shop.sent[-1] and STEP["url"] in shop.sent[-1]
    assert "1. " not in shop.sent[-1] and shop.browser.closed == ([] if "last_page" in change else ["tab1"])


def test_a_required_box_is_quoted_and_only_that_one_is_ticked(shop):
    shop.browser.extra = {"boxes": [
        {"place": "b1", "text": "Ich akzeptiere die AGB", "links": [{"text": "AGB", "url": "https://shop.example/agb"}], "required": True, "checked": False},
        {"place": "b2", "text": "Newsletter", "links": [], "required": False, "checked": False}]}
    shop.offer()
    assert "Ich akzeptiere die AGB" in shop.sent[-1] and "https://shop.example/agb" in shop.sent[-1] and "Newsletter" not in shop.sent[-1]
    assert shop.says("1", later=30) and shop.work() and shop.browser.placed[0][2] == "b1"


def test_an_order_is_offered_only_in_the_owners_private_chat(shop, monkeypatch):
    monkeypatch.setattr("nullion.users.is_owner_chat", lambda *_: False)
    made = shop.call("create_live_tracker", {
        "name": "K", "duration_seconds": 600, "probe": [{"tool_name": "stock_read", "arguments": {}}], "cart_step": STEP,
        "matcher": {"kind": "structured", "summary": "s", "conditions": [
            {"step": 0, "pointer": "/open", "op": "greater_than", "value": 20, "label": "K"}]}})
    assert made.status == "failed" and "private chat" in json.dumps([made.output, made.error])


def notice(text):
    get_chat_store().save_message(CHAT, "bot", text, channel="web", channel_label="Web", metadata={"source": "live_tracker"})


def test_a_number_that_was_sent_before_the_card_is_no_yes(shop):
    shop.offer()
    # It waited behind another message, so its turn began much later.
    assert shop.says("1", later=60, sent=-20) == shop.sent[-1] and shop.state() == "offered"
    assert "then order" in shop.says("1", turn="t10", later=90) and shop.state() == "chosen"


def test_a_notice_below_the_card_takes_the_number(shop):
    shop.offer()
    notice("Another tracker found something.")
    assert shop.says("1", later=30) is None and shop.state() == "offered"
    # A quote of the card still counts, but only of this bot's own message.
    quote = {"reply_to_message_id": "1", "reply_to_text": shop.sent[-1]}
    assert shop.says("1", turn="t10", later=40, reply_to_from_bot=True, **quote) is None and shop.state() == "offered"
    assert shop.says("1", turn="t11", later=50, reply_to_own_bot=True, **quote) and shop.state() == "chosen"


def test_right_after_a_start_the_card_is_shown_again(shop, monkeypatch):
    shop.offer()
    monkeypatch.setattr(tracker_order, "STARTED", utcnow())
    assert shop.says("1", later=30) == shop.sent[-1] and shop.state() == "offered"


def test_an_unsent_card_is_canceled_when_the_tracker_stops(shop):
    deliver, shop.deliver_all = shop.deliver_all, None
    shop.offer()
    with shop.store.connection() as db:
        db.execute("UPDATE live_tracker_notifications SET state='pending' WHERE kind=?", (tracker_order.NOTICE_KIND,))
    before = len(shop.sent)
    shop.call("stop_live_tracker", {"id": shop.ident}, "stop", "t5")
    deliver()
    assert not any("Buy now" in text for text in shop.sent[before:]) and shop.state() == "void"


def test_the_card_takes_amounts_from_the_whole_place(shop):
    shop.browser.places[5]["text"] = "Zwischensumme 1.108,50 €"
    shop.model.quotes = {5: "108,50 €"}
    shop.offer()
    assert "1.108,50" in shop.sent[-1] and "Buy now for 108,50" not in shop.sent[-1]


def test_a_higher_amount_and_an_unexplained_part_stand_on_the_card(shop):
    shop.browser.places.append({"place": "p8", "text": "Zu zahlen 131,00 €"})
    shop.browser.places[4]["text"] = "2,00 €"
    shop.offer()
    assert "“Zu zahlen 131,00 €”" in shop.sent[-1] and "couldn't see what 2.5 € of the total" in shop.sent[-1]


# Limits set ahead.

def test_within_the_limits_it_is_ordered_once_without_a_card(shop):
    shop.limits()
    for words in ("2 Karten Abendkonzert", "shop.example", "Exactly this many: 2", "110.00 EUR", "When: Karten greater than 20", "I take it as not included", "VIP; Parkplatz", "accepting the shop's ordinary terms", "3. No, only alert me."):
        assert words in shop.question
    assert "buy it" in shop.told and shop.question.count("1. ") == 1
    assert shop.state() == "chosen" and not shop.browser.placed and not any("Buy now" in text for text in shop.sent)
    assert shop.work() and len(shop.browser.placed) == 1 and shop.browser.placed[0][2] is None
    assert shop.state() == "bought" and "110.00 EUR" in shop.sent[-1] and shop.browser.whole and "used up" in shop.sent[-1]
    with shop.store.connection() as db:
        assert tracker_order.limits_of(db, shop.ident)["allowed"] is False
    assert shop.work() is None and len(shop.browser.placed) == 1


@pytest.mark.parametrize("change,why", [
    ({"max_total": "108 EUR"}, "over your limit"), ({"max_total": "$110"}, "currency"), ({"unclear": "insurance or another protection"}, "without extras"),
    ({"place": "Ticketversicherung 9,00 €"}, "“Ticketversicherung 9,00 €”"), ({"place": "Zu zahlen 131.00"}, "higher amount"),
    ({"place": "All prices in CAD"}, "currency"), ({"place": "CI$12"}, "currency"), ({"box": ""}, "has already ticked, is only about"), ({"count": 1}, "2 instead of 1"),
    ({"not_to_buy": ["Abendkonzert"]}, "you don't want: “Abendkonzert”"),
    ({"until": "soon"}, "is over"), ({"unclear": "Parkplatz"}, "“Parkplatz”"),
    ({"box": "unclear"}, "wants ticked, is only about"), ({"box": "ticked"}, "has already ticked, is only about"),
    ({"place": "Zu zahlen 131,00 €"}, "higher amount"), ({"place": "$12"}, "currency"), ({"fee": "2,00 €"}, "isn't explained"),
    ({"number": None}, "how many it is"),
])
def test_outside_the_limits_or_unclear_the_card_asks_first(shop, monkeypatch, change, why):
    limits = {key: change[key] for key in ("max_total", "count", "not_to_buy") if key in change}
    if "until" in change:
        limits["until"] = (utcnow() + timedelta(seconds=30)).isoformat()
        end = tracker_order._end
        monkeypatch.setattr(tracker_order, "_end", lambda *args: end(*args[:-1], args[-1] + timedelta(minutes=1)))
    if "unclear" in change:
        shop.model.unclear = [change["unclear"]]
    if "box" in change:
        shop.browser.extra = {"boxes": [{"place": "b1", "text": change["box"] and "AGB und Newsletter", "links": [],
                                         "required": change["box"] == "unclear", "checked": change["box"] != "unclear"}]}
        shop.model.terms = change["box"] == ""  # A yes of the model to a box without a text counts for nothing.
    if "place" in change:
        shop.browser.places.append({"place": "p8", "text": change["place"]})
    if "fee" in change:
        shop.browser.places[4]["text"] = change["fee"]
    if "number" in change:
        del shop.model.cited["number"]
    shop.limits(**limits)
    shop.deliver_all(utcnow() + timedelta(minutes=2))
    assert shop.state() == "offered" and not shop.browser.placed
    assert "didn't buy it with your limits" in shop.sent[-1] and why in shop.sent[-1] and "1. Buy now" in shop.sent[-1]


@pytest.mark.parametrize("texts,cited,why", [
    (["Night concert", "1 ticket", "Ticket $75", "Fee $5", "Total $80"], {"price_each": 2, "cost": 3, "total": 4}, ""),
    (["Night concert", "1 ticket", "Ticket $75", "Fee $5", "Total $80"], {"cost": 2, "total": 4}, "isn't explained"),
    # Half of the total has no name, and its amount looks like the ticket's.
    (["Night concert", "1 ticket", "Ticket $40", "Ticket insurance $40", "Total $80"], {"cost": 2, "total": 4}, "isn't explained"),
    (["Night concert", "1 ticket", "Ticket $40", "Ticket insurance $40", "Total $80"], {"price_each": 2, "total": 4}, "isn't explained"),
    # The page gives these lines without the old price that is crossed out in them.
    (["Night concert", "1 ticket", "Ticket $60", "Ticket insurance $20", "Total $80"], {"cost": 2, "total": 4}, "“Ticket insurance $20”"),
    (["Night concert", "1 ticket", "Ticket $80", "Subtotal $80", "To pay $104.50"], {"price_each": 2, "total": 3}, "higher amount"),
    (["Night concert", "1 ticket", "Ticket $80", "Total $80 plus 12.50 protection"], {"price_each": 2, "total": 3}, "plus 12.50 protection”"),
    # $40 is the price of both tickets, and the insurance costs as much.
    (["Night concert", "2 tickets", "Tickets $40", "Ticket insurance $40", "Total $80"], {"price_each": 2, "total": 4}, "“Ticket insurance $40”"),
    # One line or one ticket counted twice hides the insurance.
    (["Night concert", "1 ticket", "Ticket $40", "Ticket insurance $40", "Total $80"], {"price_each": 2, "cost": 2, "total": 4}, "isn't explained"),
    (["Night concert", "1 ticket", "Ticket $40", "Your ticket $40", "Ticket insurance $40", "Total $80"],
     {"price_each": 2, "cost": 3, "total": 5}, "“Ticket insurance $40”"),
    (["Night concert", "1 ticket", "Ticket insurance included", "Total $80"], {"cost": 3, "total": 3}, "isn't explained"),
    (["Night concert", "1 ticket", "Ticket $75", "Your ticket $75", "Fee $5", "Total $80"], {"price_each": 2, "cost": 4, "total": 5}, ""),
    (["Night concert", "1 ticket", "Ticket $70", "Fee $5", "Delivery $5", "Total $80"], {"price_each": 2, "cost": [3, 4], "total": 5}, ""),
    (["Night concert", "2 tickets", "Ticket $40", "Subtotal $80", "Total $80"], {"price_each": 2, "total": 4}, ""),
])
def test_every_amount_of_the_page_has_its_place_in_the_total(shop, texts, cited, why):
    shop.browser.places = [{"place": f"p{at}", "text": text} for at, text in enumerate(texts)]
    shop.model.cited = {"item": 0, "number": 1, **cited}
    shop.limits(count=int(texts[1][0]), max_total="90 USD")
    if why:
        assert shop.state() == "offered" and why in shop.sent[-1] and not shop.browser.placed, shop.sent[-1]
    else:
        assert shop.work() and len(shop.browser.placed) == 1


def _choice(text, selected, group="", seen=True):
    return {"place": f"c-{group}-{text}", "text": text, "group": group, "selected": selected, "seen": seen}


@pytest.mark.parametrize("choices,why", [
    ([_choice("Mit Ticketversicherung", True), _choice("Ohne", False)], "without extras"),
    ([_choice("Mit Ticketversicherung", False), _choice("Ohne", True)], ""),
    ([_choice("Ja, 9 €", True, "Ticketversicherung")], "without extras"),  # A list with this value, or "yes" below that heading.
    ([_choice("Geschenkpapier", True, seen=False)], "without extras"),  # Hidden, but the shop would still send it.
    ([_choice("Mit Ticketversicherung", None), _choice("Ohne", False)], "can't tell whether this is selected on the page: “Mit Ticketversicherung”"),
    ([_choice("", True)], "can't tell whether"), ([_choice("", False)], ""), ([_choice("Menü", None, seen=False)], ""),
    (None, "couldn't read what is selected"), ([_choice(f"Land {at}", False) for at in range(301)], "too many choices"),
])
def test_what_a_shop_has_selected_before_is_named_to_the_check(shop, choices, why):
    shop.browser.extra = {"choices": choices}
    shop.limits()
    named = [row["text"] for row in choices or () if row["selected"] is True and row["text"] and not row["group"]]
    assert all(text in seen["selected"] for text in named for seen in shop.model.asked if "places" in seen and len(choices) < 300)
    if why:
        assert shop.state() == "offered" and why in shop.sent[-1] and not shop.browser.placed, shop.sent[-1]
    else:
        assert shop.work() and len(shop.browser.placed) == 1


def test_a_card_without_limits_names_a_choice_that_cant_be_read(shop):
    shop.browser.extra = {"choices": [_choice("Mit Ticketversicherung", None), _choice("Ohne", False)]}
    shop.offer()
    assert "can't tell whether this is selected on the page: “Mit Ticketversicherung”" in shop.sent[-1] and "1. Buy now" in shop.sent[-1]
    [seen] = [seen for seen in shop.model.asked if "places" in seen]
    assert seen["not_selected"] == ["Ohne"] and seen["selected"] == []


def test_ordinary_terms_are_accepted_and_named_in_the_receipt(shop):
    shop.browser.extra = {"boxes": [{"place": "b1", "text": "Ich akzeptiere die AGB", "links": [{"text": "AGB", "url": "https://shop.example/agb"}],
                                     "required": True, "checked": False}]}
    shop.limits()
    assert "ordinary terms of sale" in shop.told and shop.work() and shop.browser.placed[0][2] == "b1"
    assert "Ich akzeptiere die AGB" in shop.sent[-1] and "https://shop.example/agb" in shop.sent[-1]


@pytest.mark.parametrize("answer", ["2", None])
def test_without_the_permission_the_card_asks_first(shop, answer):
    shop.limits(answer)
    assert shop.state() == "offered" and not shop.browser.placed and "1. Buy now" in shop.sent[-1]


def test_no_to_everything_puts_nothing_in_the_cart(shop):
    try:
        shop.limits("3")
    except TypeError:  # There is no step to claim.
        pass
    assert "put nothing in the cart" in shop.told and shop.state() == "void" and not shop.browser.visits


def test_only_the_number_after_the_question_allows_to_buy(shop):
    made = shop.call("create_live_tracker", {
        "name": "Konzert", "duration_seconds": 3600, "stop_after_match": True, "probe": [{"tool_name": "stock_read", "arguments": {}}],
        "matcher": {"kind": "structured", "summary": "Karten da", "conditions": [
            {"step": 0, "pointer": "/open", "op": "greater_than", "value": 99, "label": "Karten"}]},
        "cart_step": {**STEP, "buy_limits": {"count": 2, "max_total": "110 EUR"}}})
    shop.ident, question = made.output["id"], made.output["action_receipt"]["must_say"]

    def allowed():
        with shop.store.connection() as db:
            return tracker_order.limits_of(db, shop.ident)["allowed"]
    shop.runtime.store.add_conversation_event({"event_type": "conversation.chat_turn", "conversation_id": CHAT, "turn_id": "t1",
                                               "user_message": ASKED, "assistant_reply": question, "created_at": utcnow().isoformat()})
    # A model can't say it for the person, also not with their yes in words.
    shop.call("update_live_tracker", {"id": shop.ident, "cart_step_confirmed": True}, "ja", "t2")
    assert not allowed()
    # The number was written before the question could be read. It is asked again.
    assert "1. Yes, buy it within these limits." in shop.says("1", turn="t3", later=1) and not allowed()
    assert "buy it" in shop.says("1", turn="t5", later=60) and allowed()
    # Other limits in a new message are a new question.
    again = shop.call("update_live_tracker", {"id": shop.ident, "cart_step": {
        **STEP, "asked_words": "bis 200 EUR", "buy_limits": {"count": 2, "max_total": "200 EUR"}}}, "Nimm sie bis 200 EUR", "t6")
    assert "200.00 EUR" in again.output["action_receipt"]["must_say"] and not allowed()
    shop.runtime.store.add_conversation_event({"event_type": "conversation.chat_turn", "conversation_id": CHAT, "turn_id": "t6",
                                               "user_message": "bis 200", "assistant_reply": again.output["action_receipt"]["must_say"],
                                               "created_at": (utcnow() + timedelta(seconds=70)).isoformat()})
    assert shop.says("1", turn="t8", principal="user:nate", later=90) is None and not allowed()
    # And a model that changes them on its own changes nothing.
    shop.call("update_live_tracker", {"id": shop.ident, "cart_step": {**STEP, "buy_limits": {"count": 2, "max_total": "900 EUR"}}}, "ok", "t7")
    with shop.store.connection() as db:
        assert tracker_order.limits_of(db, shop.ident)["max"] == "200.00 EUR"


@pytest.mark.parametrize("wrong", [{"max_total": "110"}, {"max_total": "between $80 and $110"}, {"max_total": "$0"}, {"count": 0},
                                   {"until": "2020-01-01T00:00:00+00:00"}, {"until": "tomorrow"}, {"not_to_buy": [""]}])
def test_limits_that_nobody_could_check_are_refused(wrong):
    with pytest.raises(ValueError):
        tracker_order.read_limits({"count": 2, "max_total": "$110", **wrong}, utcnow())


@pytest.mark.parametrize("end", ["restart", "slow", "stop", "cut off", "changed"])
def test_a_used_or_ended_permission_never_orders_again(shop, monkeypatch, end):
    if end == "cut off":
        shop.browser.after = RuntimeError("cut off")
    if end == "changed":
        shop.browser.after = {"pressed": False, "reason": "shown_changed", "changed": [{"place": "p5", "was": "Gesamt 108,50 €", "now": "Gesamt 9 €"}]}
    shop.limits()
    if end == "restart":
        monkeypatch.setattr(tracker_order, "PROCESS", "next")
    if end == "stop":
        shop.call("stop_live_tracker", {"id": shop.ident}, "stop", "t5")
    shop.work(utcnow() + timedelta(seconds=200 if end == "slow" else 1))
    assert shop.state() == {"stop": "void", "cut off": "unclear"}.get(end, "not_bought")
    assert shop.work() is None and len(shop.browser.placed) == (end in {"cut off", "changed"})


def test_a_shop_that_shows_no_total_is_never_ordered_from(shop):
    del shop.model.cited["total"]
    shop.limits()
    assert shop.state() == "void" and shop.work() is None and not shop.browser.placed and "finish the order yourself" in shop.sent[-1]


@pytest.mark.parametrize("limit,total,page,fits", [
    ("80 USD", "Total $80", [], True), ("$80", "Total $80.00 USD", [], True), ("80 USD", "USD $80", [], True),
    ("$80 CAD", "Total $80", [], False), ("$80 CAD", "Total $80 CAD", [], True), ("80 USD", "Total $80", ["Prices in CAD"], False),
    ("80 CAD", "Total $80", ["Prices in CAD"], True), ("80 USD", "CA$80", [], False),
    ("80 USD", "CI$80", [], False), ("80 USD", "Total CI $80", [], False), ("80 USD", "US $80", [], True), ("80 USD", "US$80", [], True),
    ("5000 INR", "Rs 5000", [], False), ("5000 INR", "₹5000", [], True), ("5000 INR", "INR 5000", [], True),
    ("5000 JPY", "5000 CNY", [], False), ("5000 JPY", "5,000円", [], True), ("5000 JPY", "¥5000", [], False),
    ("500 SEK", "500 NOK", [], False), ("500 SEK", "500 kr", [], False), ("500 SEK", "500 SEK", [], True), ("80 EUR", "80 €", [], True),
])
def test_a_sign_that_several_currencies_share_fits_only_if_it_is_clear(limit, total, page, fits):
    allowed = tracker_order.read_limits({"count": 1, "max_total": limit}, utcnow())["currency"]
    seen = tracker_order._currency(total, page)
    named = {code for text in page for code in tracker_order._codes(text)} - {seen}
    assert (bool(seen) and seen == allowed and not named) is fits


@pytest.mark.parametrize("unclear", ["5000 ¥", "500 kr", "CI$80", "Rs 5000"])
def test_a_highest_total_without_a_clear_currency_is_refused(unclear):
    with pytest.raises(ValueError, match="code of its currency"):
        tracker_order.read_limits({"count": 1, "max_total": unclear}, utcnow())


def test_what_wasnt_checked_is_never_ordered(shop, monkeypatch):
    """The end was over when the page was read, so nobody looked at the list. Then the tracker got more time."""
    real = tracker_order._over
    monkeypatch.setattr(tracker_order, "_over", lambda *args: ["over"])
    look = tracker_order.finish

    def later(*args):
        monkeypatch.setattr(tracker_order, "_over", real)
        return look(*args)
    monkeypatch.setattr(tracker_order, "finish", later)
    shop.limits(not_to_buy=["Abendkonzert"])
    assert shop.state() == "offered" and "hadn't checked everything" in shop.sent[-1] and not shop.browser.placed


def test_the_yes_ends_with_its_condition_and_at_its_time(shop):
    def later(made):
        at = shop.store.get(shop.ident)["expires_at"]
        job = shop.call("update_live_tracker", {"id": shop.ident, "duration_seconds": 90000}, "länger", "t3").output
        with shop.store.connection() as db:
            limits = tracker_order.limits_of(db, shop.ident)
        assert limits["allowed"] is True and limits["until"] == at < job["expires_at"]
        changed = shop.call("update_live_tracker", {"id": shop.ident, "matcher": {"kind": "structured", "summary": "Karten da", "conditions": [
            {"step": 0, "pointer": "/open", "op": "greater_than", "value": 5, "label": "Karten"}]}}, "ab 5", "t4")
        assert changed.status == "completed", changed
        question = changed.output["action_receipt"]["must_say"]
        assert "When: Karten greater than 5" in question and "1. Yes, buy it within these limits." in question
        with shop.store.connection() as db:
            assert tracker_order.limits_of(db, shop.ident)["allowed"] is False
    asked = []

    def both(made):
        shop.question = made.output["action_receipt"]["must_say"]
        shop.runtime.store.add_conversation_event({
            "event_type": "conversation.chat_turn", "conversation_id": CHAT, "turn_id": "t1", "user_message": ASKED,
            "assistant_reply": shop.question, "created_at": (utcnow() - timedelta(minutes=1)).isoformat()})
        assert "buy it" in shop.says("1", turn="t2")
        later(made)
        asked.append(True)
    shop.offer({**STEP, "buy_limits": {"count": 2, "max_total": "110 EUR"}}, both)
    assert asked and shop.state() == "offered" and not shop.browser.placed


@pytest.mark.parametrize("end", ["expired", "matched"])
def test_a_condition_changed_after_the_end_needs_a_new_yes_to_buy(shop, end):
    def allowed():
        with shop.store.connection() as db:
            return tracker_order.limits_of(db, shop.ident)["allowed"]

    def match(at):
        job, token = shop.store.claim(1, now=at)
        assert shop.store.finish(job["id"], token, Observation("matched", "Karten da", match_keys=(at.isoformat(),)), now=at)

    def change(made):
        with shop.store.connection() as db:
            tracker_order.allow(db, shop.ident, True)
        assert allowed()
        if end == "expired":
            shop.store.expire(utcnow() + timedelta(hours=2))
        else:
            match(utcnow() + timedelta(minutes=4))
        changed = shop.call("update_live_tracker", {"id": shop.ident, "matcher": {"kind": "structured", "summary": "Karten da", "conditions": [
            {"step": 0, "pointer": "/open", "op": "greater_than", "value": 5, "label": "Karten"}]}}, "ab 5", "t5")
        assert changed.output["state"] == end and not changed.output["action_receipt"].get("must_say"), changed
        assert not allowed()
        # The question can only be answered once the tracker runs again.
        assert shop.says("1", turn="t6", later=60) is None and not allowed()
        resumed = shop.call("resume_live_tracker", {"id": shop.ident, "duration_seconds": 7200}, "weiter", "t7")
        shop.question = resumed.output["action_receipt"]["must_say"]
        assert "When: Karten greater than 5" in shop.question and "1. Yes, buy it within these limits." in shop.question
        assert not allowed()
        match(utcnow() + timedelta(minutes=5))
        raise StopIteration

    with pytest.raises(StopIteration):
        shop.offer({**STEP, "buy_limits": {"count": 2, "max_total": "110 EUR"}}, change)
    shop.deliver_all()
    if step := tracker_cart_step.claim(shop.store, utcnow() + timedelta(minutes=6)):
        shop.engine._run_cart_step(*step)
    shop.work()
    # Without the new yes, the card with the final price asks.
    assert shop.state() == "offered" and not shop.browser.placed and not allowed()


def test_a_stopped_and_resumed_tracker_has_no_permission_left(shop):
    def stop(made):
        with shop.store.connection() as db:
            tracker_order.allow(db, shop.ident, True)
        shop.call("stop_live_tracker", {"id": shop.ident}, "stop", "t5")
        with shop.store.connection() as db:
            assert tracker_order.get(db, shop.ident)["state"] == "void" and not tracker_order.wanted(db, shop.ident)
        changed = shop.call("update_live_tracker", {"id": shop.ident, "matcher": {"kind": "structured", "summary": "Karten da", "conditions": [
            {"step": 0, "pointer": "/open", "op": "greater_than", "value": 5, "label": "Karten"}]}}, "ab 5", "t5b")
        assert changed.output["state"] == "stopped" and not changed.output["action_receipt"].get("must_say"), changed
        resumed = shop.call("resume_live_tracker", {"id": shop.ident}, "weiter", "t6")
        assert resumed.status == "completed", resumed
        said, step = tracker_cart_step.explain(shop.store.cart_step(shop.ident)), resumed.output["cart_step"]
        assert "no longer buy it" in said and "buy it within" not in said and "and buy it:" not in said, said
        assert "buy_limits" not in step and "offer_purchase" not in step and shop.store.cart_step(shop.ident)["press"] == ""
        shop.stopped = True
        raise StopIteration
    try:
        shop.offer({**STEP, "buy_limits": {"count": 2, "max_total": "110 EUR"}}, stop)
    except StopIteration:
        pass
    assert shop.stopped
