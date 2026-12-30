"""Offer to order what a tracker put in the cart. Only the person's own 1 below the final price orders, and only once.

After the cart step a website visit looks for the last page before the order. The browser keeps that page in a tab of
its own and judges its button without a press. The person then gets one card with what the page shows. The number is
saved here, because the chat can run in another process than the tab. The process that holds the tab loads the page
again, compares it with the card and presses once. `press_guard.py` stays the only rule for the press.

The person can also set limits ahead: what, how many, the highest total, until when and what not to buy. Then no card is
needed if the last page fits all of them. That is the only difference. The way there, the comparison and the single press
are the same, and whatever doesn't fit or isn't clear brings the card.

States: `wanted` until the cart holds the item, then `due`, `preparing`, `offered`, `chosen`, `started`, and at the end
`bought`, `not_bought`, `unclear`, `declined`, `expired` or `void`. Nothing leads back to an earlier state.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import logging
import re
import time
from urllib.parse import urlsplit
from uuid import uuid4

log = logging.getLogger(__name__)

NOTICE_KIND = "order"
# The tabs live in this process. After a restart no offer of an earlier one can be carried out.
PROCESS = uuid4().hex
LEASE_SECONDS = 120
# The browser closes the tab after ten minutes, and the order itself needs a moment.
OFFER_SECONDS = 9 * 60
START_WITHIN_SECONDS = 60
# A number that arrives right after the card was meant for something else.
SEEN_SECONDS = 4
MOST_CHOICES = 300  # More than that on one page can't be checked with care.
MAX_STEPS = 20
# These say that the button itself orders. On a checkout page any other button is held too, such as one for a voucher.
ORDERS = {"says_so", "dialog_says_so"}
ROLES = ("total", "item", "number", "price_each", "cost", "address", "payment")

# After its start, a chat service first gets the messages that waited for it. A number among them can be older than the card.
STARTED = datetime.now(timezone.utc)
CATCHING_UP_SECONDS = 60
MOST_NOT_TO_BUY = 8

WITH_THE_CART = "Then I look up the final price and send you a card. Only your 1 below that card orders."
OFFER_SCHEMA = {
    "type": "boolean",
    "description": "True only if the user also asked to buy or order the item. After the cart they then get a card with the final "
                   "price, and nothing is ordered before they answer that card."}
LIMITS_SCHEMA = {
    "type": "object",
    "description": "Only if the user wants the item bought without being asked again at the end. Give what they said. Nullion shows them "
                   "all of it with a question of its own, and only their number in answer to it allows the order. If they named no "
                   "highest total, ask for it first and set only offer_purchase until then.",
    "properties": {
        "count": {"type": "integer", "minimum": 1, "maximum": 20, "description": "Exactly how many to buy."},
        "max_total": {"type": "string", "maxLength": 40, "description": "The highest total with all fees, with its currency, such as $80 or 95 EUR."},
        "until": {"type": "string", "description": "Optional ISO time with offset after which nothing may be bought any more."},
        "not_to_buy": {"type": "array", "maxItems": MOST_NOT_TO_BUY, "items": {"type": "string", "minLength": 1, "maxLength": 120},
                       "description": "What the user does not want, each on its own, in their words."},
    },
    "required": ["count", "max_total"],
    "additionalProperties": False,
}

TABLE = """
    CREATE TABLE IF NOT EXISTS live_tracker_orders (
        tracker_id TEXT PRIMARY KEY, id TEXT NOT NULL, state TEXT NOT NULL, item TEXT NOT NULL, url TEXT NOT NULL,
        conversation_id TEXT NOT NULL, cart_url TEXT NOT NULL DEFAULT '', owner TEXT NOT NULL DEFAULT '',
        tab TEXT NOT NULL DEFAULT '', card TEXT NOT NULL DEFAULT '{}', text TEXT NOT NULL DEFAULT '', limits TEXT NOT NULL DEFAULT '',
        valid_until TEXT NOT NULL DEFAULT '', lease_until TEXT NOT NULL DEFAULT '');
"""


def _stamp(value: datetime) -> str:
    from nullion.live_tracking import timestamp

    return timestamp(value)


def _spaces(text) -> str:
    return " ".join(str(text or "").split())


def _words(text) -> str:
    """A message without its layout, which every chat app shows in its own way."""
    return re.sub(r"\W+", "", str(text or ""))


def _when(value) -> datetime | None:
    try:
        said = datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return None
    return said if said.tzinfo else said.astimezone()


def get(db, ident) -> dict | None:
    row = db.execute("SELECT * FROM live_tracker_orders WHERE tracker_id=?", (ident,)).fetchone()
    return dict(row) if row else None


def _set(db, order, state, **values) -> None:
    values = {"state": state, **values}
    db.execute(f"UPDATE live_tracker_orders SET {','.join(f'{key}=?' for key in values)} WHERE id=?", (*values.values(), order["id"]))


def _notice(store, db, order, text, now, *, until=None) -> None:
    row = db.execute("SELECT payload FROM live_trackers WHERE id=?", (order["tracker_id"],)).fetchone()
    if row:
        store._notice(db, json.loads(row[0]), NOTICE_KIND, text, now, deliver_before=until,
                      notice_id=f"{order['tracker_id']}:order:{order['id']}:{uuid4().hex[:8]}")


# The limits the person sets ahead.

# Signs that several currencies share, with the codes that tell them apart. A bare "$" or "£" counts as the dearest of them,
# so that an order is never dearer than it was allowed. "¥" and "kr" stay open without a code.
_SHARED = {
    "$": frozenset("usd cad aud nzd sgd hkd mxn twd ars clp cop bbd bmd bnd bsd bzd fjd gyd jmd kyd lrd nad srd ttd xcd".split()),
    "£": frozenset({"gbp", "egp", "syp", "lbp", "sdg", "gip", "fkp", "shp"}), "¥": frozenset({"jpy", "cny"}),
    "kr": frozenset({"sek", "nok", "dkk", "isk"}), "₹": frozenset({"inr", "pkr", "lkr", "npr", "mur", "scr"}),
}
_BARE = {"$": "usd", "£": "gbp", "₹": "inr"}
_WRITTEN = {"円": "jpy", "yen": "jpy", "元": "cny", "rmb": "cny", "yuan": "cny"}
_SIGNS = {"€": "eur", "₩": "krw", "zł": "pln", "kč": "czk", "ft": "huf", "₺": "try", "r$": "brl", "฿": "thb", "₱": "php", "₫": "vnd", "₽": "rub", "₴": "uah"}


def _codes(text) -> set[str]:
    """The currencies that a text names by a code, also directly beside a number."""
    from nullion.item_values import plain

    text = plain(text)
    known = frozenset().union(*_SHARED.values())
    return {code for word in re.findall(r"[^\W\d_]+", text) if (code := _WRITTEN.get(word, word)) in known} | {
        code for sign, code in _WRITTEN.items() if not sign.isascii() and sign in text}


def _unknown_sign(text) -> bool:
    """Whether letters make a shared sign another currency than the bare one, such as CI$ or Rs. "US $80" is the bare one."""
    from nullion.item_values import _DOLLARS, _amounts, plain

    before = {word.casefold() for word in re.findall(r"([^\W\d_]+)\$|\b([A-Z]{1,3})\s\$", str(text)) for word in word if word}
    if any(word + "$" not in _DOLLARS and word not in {"r", *_SHARED["$"]} for word in before):
        return True
    return any(unit == "₹" for unit, _ in _amounts(plain(text))) and "₹" not in text and not _codes(text)


def _currency(text, elsewhere=()) -> str:
    """The one currency of the amount in this text, or nothing if it could be another one. `elsewhere` is the rest of the page."""
    from nullion.item_values import _amounts, plain

    units = {unit for unit, _ in _amounts(plain(text))}
    if len(units) != 1 or _unknown_sign(text):
        return ""
    [unit] = units
    family = next((codes for sign, codes in _SHARED.items() if unit == sign or unit in codes), None)
    if family is None:
        return unit if not _codes(text) else ""
    named = _codes(text) | ({unit} if unit in family else set())
    if not named:
        named = {code for other in elsewhere for code in _codes(other)} or {_BARE.get(unit)}
    return next(iter(named)) or "" if len(named) == 1 else ""


def _decimals(text) -> set:
    """Numbers with two decimals and no currency beside them, as some shops write a total."""
    from nullion.item_values import _MONEY, _number, plain

    return {_number(number) for number in re.findall(
        r"(?<![\d.,:/-])\d{1,3}(?:[.,' ]?\d{3})*[.,]\d{2}(?![\d%:/-]|[.,]\d)", _MONEY.sub(" ", plain(text)))}


def condition_text(matcher) -> str:
    """When the tracker alerts, in words for the question about the limits."""
    if matcher.get("kind") == "semantic":
        return _spaces(matcher.get("instruction"))
    rows = [" ".join(filter(None, [_spaces(row.get("label") or row.get("pointer")), str(row.get("op") or "").replace("_", " "),
                                   "" if row.get("value") is None else str(row["value"])])) for row in matcher.get("conditions") or ()]
    return " and ".join(rows)

def read_limits(value, now: datetime) -> dict | None:
    """The limits as the card shows them, or a ValueError that says what is missing."""
    from nullion.item_values import _amounts, plain

    if value is None:
        return None
    if not isinstance(value, dict) or type(value.get("count")) is not int or not 1 <= value["count"] <= 20:
        raise ValueError("buy_limits needs a count from 1 to 20.")
    said = _spaces(value.get("max_total"))
    amounts = _amounts(plain(said))
    if len(amounts) != 1 or next(iter(amounts))[1] <= 0:
        raise ValueError("buy_limits needs max_total as one amount with its currency. If the user named none, ask them.")
    [(_, amount)] = amounts
    currency = _currency(said)
    if not currency:
        raise ValueError("max_total needs the code of its currency, such as JPY or CNY, because several share that sign. Ask the user if it isn't clear.")
    until = _when(value["until"]) if value.get("until") else None
    if value.get("until") and (until is None or until <= now):
        raise ValueError("until in buy_limits must be a time in the future, with its offset.")
    listed = value.get("not_to_buy") or []
    if not isinstance(listed, list) or len(listed) > MOST_NOT_TO_BUY or any(not isinstance(row, str) or not _spaces(row) for row in listed):
        raise ValueError(f"not_to_buy in buy_limits takes up to {MOST_NOT_TO_BUY} texts.")
    # As the code read it, so that the person confirms exactly what is compared later.
    shown = f"{amount:,.2f} {_SIGNS.get(currency, currency).upper()}"
    return {"count": value["count"], "max": shown, "currency": currency, "amount": str(amount), "until": _stamp(until) if until else "",
            "not_to_buy": [_spaces(row) for row in listed], "allowed": False}


def limits_of(db, ident) -> dict | None:
    row = get(db, ident)
    return json.loads(row["limits"]) if row and row["limits"] else None


def bind(limits, job) -> dict:
    """The limits as the question asks about them: for this condition, and until a fixed time that no later change moves."""
    return {**limits, "allowed": False, "condition": condition_text(job["matcher"]),
            "until": min(filter(None, (limits["until"], job["expires_at"])))}


def condition_changed(db, ident, matcher) -> bool:
    """The yes was for the old condition, so it is over. True if the question about the limits is open again."""
    order = get(db, ident)
    if not order or not order["limits"] or order["state"] == "started":
        return False
    limits = {**json.loads(order["limits"]), "allowed": False, "condition": condition_text(matcher)}
    db.execute("UPDATE live_tracker_orders SET limits=? WHERE tracker_id=?", (json.dumps(limits, ensure_ascii=False), ident))
    return order["state"] == "wanted"


def allow(db, ident, yes: bool) -> None:
    """The person's own number below the limits. A no takes them back, and the order is only offered then."""
    limits = limits_of(db, ident)
    if limits:
        value = json.dumps({**limits, "allowed": True}, ensure_ascii=False) if yes else ""
        db.execute("UPDATE live_tracker_orders SET limits=? WHERE tracker_id=? AND state='wanted'", (value, ident))


def limits_text(limits) -> str:
    from nullion.live_tracking import local_time

    rows = [f"When: {limits['condition']}", f"Exactly this many: {limits['count']}",
            f"Highest total for all of it, with all fees: {limits['max']}", f"Until: {local_time(limits['until'])}",
            "Not to buy: " + ("; ".join(limits["not_to_buy"]) or "nothing named")]
    return "\n".join(f"- {row}" for row in rows)


LIMITS_RULES = ("I order once at most, with the address and the way of paying that the shop has saved, and I type no payment or personal "
                "details. If anything is over these limits, on your list or not clear, I order nothing and ask you with the final price. "
                "I can only go by what the shop's last page says. If it doesn't mention something on your list, I take it as not included.")
LIMITS_TERMS = ("Your yes includes accepting the shop's ordinary terms of sale for this one order. I never agree to a newsletter, insurance, a "
                "subscription or saving a card. If the shop insists on one of these, I ask you.")
LIMITS_PRESS = ("This also covers one press of a button like “Buy tickets” if the page has no cart button. I send it only if it clearly "
                "changes just the cart. If you're signed in there with a saved card, I can't fully rule out that the shop orders at once, before I can check your "
                "highest total.")
LIMITS_OPTIONS = ("1. Yes, buy it within these limits.\n2. No, put it in the cart and ask me before you order.\n"
                  "3. No, only alert me.")


def _over(limits, job, card, now) -> list[str]:
    """What the code itself finds outside the limits. Checked when the page was read and again right before the order starts."""
    from decimal import Decimal

    facts, reasons = card["facts"], []
    until = min(limits["until"], job["expires_at"])
    if not limits["allowed"]:
        reasons.append("Your permission to buy isn't open any more.")
    if until <= _stamp(now):
        reasons.append("The time for your limits is over.")
    if facts["count"] != limits["count"]:
        reasons.append(f"The page shows {facts['count']} instead of {limits['count']}." if facts["count"] else "The page doesn't clearly show how many it is.")
    if not facts["currency"] or facts["mixed"] or facts["currency"] != limits["currency"]:
        reasons.append("The total isn't clearly in the currency of your limit.")
    elif Decimal(facts["total"]) > Decimal(limits["amount"]):
        reasons.append(f"The total is over your limit of {limits['max']}.")
    if facts["higher"]:
        reasons.append("The page also shows a higher amount than the total.")
    if facts["unexplained"]:
        reasons.append("Part of the total isn't explained on the page.")
    if facts["uncited"]:
        reasons.append("The page shows an amount that I couldn't place: " + ", ".join(f"“{text}”" for text in facts["uncited"][:3]) + ".")
    return reasons


STATES = ("In what you see, 'selected' lists what the shop will use for this order, also if the user never chose it, and 'not_selected' what it "
          "won't. ")


def _selections(choices):
    """What the page has selected and what not, in words, and the choices whose state nobody can tell."""
    named = [(row, _spaces(": ".join(filter(None, [row.get("group"), row.get("text")])))) for row in choices]
    # A hidden choice counts only if it is selected, because the shop may still send it.
    return ([words for row, words in named if row.get("selected") is True and row.get("text")],
            [words for row, words in named if row.get("selected") is False and row.get("seen") and row.get("text")],
            [words for row, words in named if row.get("seen") and (row.get("selected") is None or row["selected"] and not row.get("text"))])


def _not_clear(limits, card, places, boxes, choices, model_client) -> list[str]:
    """What needs reading: whether it is something the person doesn't want, and what a required box agrees to. Only a clear yes passes."""
    from concurrent.futures import ThreadPoolExecutor
    from contextvars import copy_context

    from nullion.item_values import plain
    from nullion.live_tracking import _stands_in, evaluate_semantic

    item = plain(card["said"]["item"])
    if choices is None:
        return ["I couldn't read what is selected on the page."]
    selected, others, unknown = _selections(choices)
    if unknown:
        return ["I can't tell whether this is selected on the page: " + ", ".join(f"“{words[:120]}”" for words in unknown[:3]) + "."]
    if len(selected) + len(others) > MOST_CHOICES:
        return ["The page has too many choices to check them all."]
    seen = [{"item": card["said"]["item"], "places": [{key: row[key] for key in ("label", "text") if row.get(key)} for row in places],
             "boxes": [{"text": _spaces(row["text"]), "ticked": bool(row.get("checked"))} for row in boxes],
             "selected": selected, "not_selected": others}]
    states = STATES + "The same goes for boxes that are ticked or not. An offer in 'places' that is in neither list and in no box is open. "

    def clearly(instruction, shown):
        try:
            return evaluate_semantic({"kind": "semantic", "history_mode": "current", "instruction": instruction}, shown, model_client).status == "matched"
        except Exception:
            log.warning("Could not check a limit of an order", exc_info=True)
            return False

    def extra():
        # What a yes to the limits never covers. A shop can have chosen it before, as a line, a choice or a sentence.
        return "" if clearly(
            "This is the last page of a shop before an order. " + states + "Match only if nothing on the page makes this order also include or agree to one of "
            "these: insurance or another protection, a subscription, membership, trial or renewal, a newsletter or other advertising, a donation, "
            "saving a card or details, opening an account, or any other paid extra beside the item, such as a gift wrap, a faster delivery or an "
            "upgrade. Something selected that names one of them is no match, also if its price is part of the total. Fees and delivery that every "
            "order of this shop has are no extras. An offer that is clearly not selected is fine. If the page leaves it open, it is no match.", seen
        ) else "It isn't clear that the order comes without extras, such as an insurance, a subscription or a newsletter."

    def unwanted(listed):
        if _stands_in(plain(listed), item):
            return f"The item names something you don't want: “{listed}”."
        return "" if clearly(
            "This is the last page of a shop before an order. " + states + "The user said what they do NOT want to buy. Match only if the page itself makes "
            f"clear that nothing in this order is, or includes, this: “{listed}”. This can be a thing or a property, such as a kind of seat or a "
            "condition. Look at everything the page says about the order: the item and every note about it, each line, the selected choices and the ticked "
            "boxes. Go by what it means, also in other words or as a kind of it. If one of these is this or could mean it, or an offer of it is open, it "
            "is no match. If none could, that is clear, also if the page never mentions it, or if it stands only in 'not_selected' or in a box that "
            "isn't ticked.", seen
        ) else f"It isn't clear that this is none of what you don't want: “{listed}”."

    with ThreadPoolExecutor(max_workers=4) as pool:
        reasons = [reason for reason in pool.map(lambda job: job[0].run(unwanted, job[1]), [
            (copy_context(), row) for row in limits["not_to_buy"]]) if reason]
        reasons += filter(None, [extra()])
    # The person's yes to the limits includes the ordinary terms, and nothing else that a box can ask for. A shop can also
    # have ticked a box before, such as one for insurance.
    for box, state in [*((row, "wants ticked") for row in [card.get("box")] if row), *((row, "has already ticked") for row in card["ticked"])]:
        if box["cut"] or not _spaces(box["text"]) or not clearly(
                f"This is the text of a box that a shop {state} for an order. Match only if a tick there does nothing more than accept the "
                "shop's or the organizer's ordinary terms, privacy notice or refund rules for this one order, or say that the billing address is "
                "the delivery address. The terms can have any ordinary name, such as conditions of sale or house rules, and what stands in them is not "
                "asked here. Terms of another product or service, such as an insurance, a membership or a payment plan, are no match, also if only "
                "a link names them. It is no match if the text or a link also agrees to "
                "a newsletter or other advertising, insurance, a subscription or renewal, an account, saving a card or details, another purchase "
                "or fee, a declaration about the buyer such as their age, or if that isn't clear.",
                [{"text": _spaces(box["text"]), "links": [_spaces(link["text"]) for link in box["links"]]}]):
            reasons.append(f"It isn't clear that this box, which the shop {state}, is only about its ordinary terms: “{_spaces(box['text'])[:200]}”.")
    return reasons


# What belongs to the cart step. The caller holds the write transaction.

def want(db, ident, step) -> None:
    """Save that the person wants the offer, with the cart step it belongs to. A new step without it takes it back."""
    current = get(db, ident)
    if current and current["state"] in {"due", "preparing", "offered", "chosen", "started"}:
        from nullion.tracker_cart_step import CartStepError

        raise CartStepError("The order for the last cart step is still open. Wait until it is settled, or stop the tracker.")
    db.execute("DELETE FROM live_tracker_orders WHERE tracker_id=?", (ident,))
    if step.get("offer_purchase"):
        limits = ""
        if step.get("buy_limits"):
            job = json.loads(db.execute("SELECT payload FROM live_trackers WHERE id=?", (ident,)).fetchone()[0])
            limits = json.dumps(bind(step["buy_limits"], job), ensure_ascii=False)
        db.execute("INSERT INTO live_tracker_orders(tracker_id,id,state,item,url,conversation_id,limits) VALUES (?,?,'wanted',?,?,?,?)",
                   (ident, step["id"], step["item"], step["url"], step["conversation_id"], limits))


def wanted(db, ident) -> bool:
    return (get(db, ident) or {}).get("state") == "wanted"


def withdraw(db, ident) -> None:
    """The person stopped the tracker or took the step back. An order that has started can't be taken back."""
    db.execute("UPDATE live_tracker_orders SET state='void' WHERE tracker_id=? AND state IN ('wanted','due','preparing','offered','chosen')", (ident,))
    if (get(db, ident) or {}).get("state") == "void":
        db.execute("UPDATE live_tracker_orders SET limits='' WHERE tracker_id=?", (ident,))
        # A card that wasn't sent yet would offer what is over.
        db.execute("UPDATE live_tracker_notifications SET state='canceled' WHERE tracker_id=? AND kind=? AND state='pending'", (ident, NOTICE_KIND))


def after_cart(db, step, result) -> bool:
    """Whether the offer comes next. It needs a cart that was seen with the item."""
    if not wanted(db, step["tracker_id"]):
        return False
    done = result["state"] == "done"
    _set(db, {"id": step["id"]}, "due" if done else "void", cart_url=str(result.get("cart_url") or ""))
    return done


# The number of the person. It can arrive in another process than the one that holds the tab.

def answer_reply(runtime, *, prompt, conversation_id, principal_id, reply_context, came_at=None):
    """What the person hears after a number that belongs to an offered order, or None if it belongs to something else.

    A number that quotes the card counts. A bare one counts only if nothing else is open and the card was the last
    message for a moment. Otherwise the card is shown again, and the number after that one counts.
    """
    from nullion.chat_store import get_chat_store
    from nullion.live_tracking import utcnow
    from nullion.live_tracking_tools import tracker_store_for_registry
    from nullion.users import is_owner_chat, member_principal

    selected, context = _spaces(prompt).rstrip("."), reply_context if isinstance(reply_context, dict) else {}
    registry = getattr(runtime, "active_tool_registry", None)
    if (selected not in {"1", "2"} or not conversation_id or registry is None or member_principal(principal_id) is not None
            or not is_owner_chat(conversation_id, None)):
        return None
    store, now = tracker_store_for_registry(registry), utcnow()
    with store.connection() as db:
        orders = [dict(row) for row in db.execute(
            "SELECT * FROM live_tracker_orders WHERE conversation_id=? AND text!='' ORDER BY valid_until DESC LIMIT 20", (conversation_id,))]
    if not orders:
        return None
    quoted = _words(context.get("reply_to_text"))
    if quoted or context.get("reply_to_message_id"):
        order = next((order for order in orders if _words(order["text"]) == quoted), None)
        return _choose(store, order, int(selected), now) if order and context.get("reply_to_own_bot") is True else None
    # What counts is when the number was sent. It can have waited behind another message.
    order = next((order for order in orders if order["state"] == "offered" and order["valid_until"] > _stamp(now)), None)
    if order is None:
        return None
    events = runtime.store.list_recent_conversation_events_after_reset
    turn = next(iter(events(conversation_id, event_type="conversation.chat_turn", limit=1)), {})
    rows = [row for row in get_chat_store().load_messages(conversation_id, limit=16) if row.get("role") == "bot"]
    said_at, card = _when(turn.get("created_at")), _words(order["text"])
    cards = [at for row in rows if card in _words(row.get("text")) and (at := _when(row.get("created_at")))]
    if card in _words(turn.get("assistant_reply")) and said_at:
        cards.append(said_at)
    if not cards:
        return None
    since = max(cards)
    below = next((rows[at + 1:] for at in range(len(rows) - 1, -1, -1) if card in _words(rows[at].get("text"))), rows)
    others = [_when(row.get("created_at")) for row in below]
    others += [said_at] if turn and card not in _words(turn.get("assistant_reply")) else []
    # The history saves whole seconds, so what came in the same second counts as newer unless it stands above the card.
    if any(at is None or at >= since.replace(microsecond=0) for at in others):
        return None  # Something else was said last.
    if (not sent_after(came_at, since) or (now - STARTED).total_seconds() < CATCHING_UP_SECONDS
            or _other_question(runtime, store, turn, conversation_id, now)):
        return order["text"], order
    return _choose(store, order, int(selected), now)


def sent_after(came_at, shown_at) -> bool:
    """Whether the person had a moment to read it before they sent this. Without a known time they had not."""
    shown_at = shown_at if isinstance(shown_at, datetime) else _when(shown_at)
    return bool(came_at and shown_at) and (came_at - shown_at).total_seconds() >= SEEN_SECONDS


def _other_question(runtime, store, turn, conversation_id, now) -> bool:
    """Whether another question is open that this number could answer, wherever it stands in the chat."""
    from nullion.approval_context import approval_belongs_to_conversation
    from nullion.approvals import ApprovalStatus

    if turn.get("numbered_choices") or turn.get("pending_request") or store.cart_questions(conversation_id):
        return True
    if any(approval.status is ApprovalStatus.PENDING and approval_belongs_to_conversation(runtime.store, approval, conversation_id)
           for approval in runtime.store.list_approval_requests()):
        return True
    with store.connection() as db:
        return bool(db.execute("SELECT 1 FROM live_tracker_choices WHERE conversation_id=? AND selected IS NULL AND valid_until>?",
                               (conversation_id, _stamp(now))).fetchone())


def _choose(store, order, option, now):
    with store.connection() as db:
        db.execute("BEGIN IMMEDIATE")
        current = get(db, order["tracker_id"])
        if current is None or current["id"] != order["id"] or current["state"] != "offered" or current["valid_until"] <= _stamp(now):
            state = current["state"] if current and current["id"] == order["id"] else "expired"
            return {"chosen": "I'm already on it. I'll tell you how it went.", "started": "I'm already on it. I'll tell you how it went.",
                    "bought": "This was already ordered. I didn't order it again.",
                    "unclear": "I already pressed the order button once. Please check your orders before you buy it yourself."}.get(
                        state, "That offer is over, so I ordered nothing.") + f"\n\n{order['url']}", order
        if option == 2:
            _set(db, current, "declined")
            return f"Okay, I order nothing. It stays in the cart as long as the shop keeps it: {order['item']}.", order
        _set(db, current, "chosen", lease_until=_stamp(now + timedelta(seconds=START_WITHIN_SECONDS)))
    return "I'm checking the page once more and then order it. I'll tell you how it went.", order


# The process that holds the tab.

def claim(store, now: datetime) -> tuple[dict, dict] | None:
    """The next order to work on, saved as begun. Whatever was cut off or came too late ends here."""
    stamp = _stamp(now)
    with store.connection() as db:
        if not db.execute("SELECT 1 FROM live_tracker_orders WHERE state IN ('due','preparing','offered','chosen','started') LIMIT 1").fetchone():
            return None
        db.execute("BEGIN IMMEDIATE")
        for row in db.execute("SELECT * FROM live_tracker_orders WHERE state IN ('due','preparing','offered','chosen','started') "
                              "ORDER BY state!='chosen'").fetchall():
            order = dict(row)
            job_row = db.execute("SELECT payload FROM live_trackers WHERE id=?", (order["tracker_id"],)).fetchone()
            if job_row is None:
                _set(db, order, "void")
                continue
            job, state, ours = json.loads(job_row[0]), order["state"], order["owner"] == PROCESS
            if state == "started":
                if order["lease_until"] <= stamp:
                    _end(store, db, job, order, {"state": "unclear"}, now)
            elif state == "preparing":
                if order["lease_until"] <= stamp:
                    _end(store, db, job, order, {"state": "void", "reason": "Looking up the final price was cut off."}, now)
            elif state == "offered":
                if not ours or order["valid_until"] <= stamp:
                    # The card says until when it counts. Only an earlier end needs a message.
                    if ours:
                        _set(db, order, "expired")
                    else:
                        _end(store, db, job, order, {"state": "void", "reason": "Nullion was restarted, so the offer above is over."}, now)
            elif state == "chosen":
                if not ours or min(order["lease_until"], order["valid_until"]) <= stamp:
                    _end(store, db, job, order, {"state": "not_bought", "reason": "I couldn't start in time after your answer." if order["text"] else
                                                       "I couldn't start in time after I checked the page."}, now)
                    continue
                limits = json.loads(order["limits"]) if order["limits"] else None
                if not order["text"] and (over := _over(limits, job, json.loads(order["card"]), now) if limits else [
                        "Your permission to buy isn't open any more."]):
                    _end(store, db, job, order, {"state": "not_bought", "reason": " ".join(over)}, now)
                    continue
                # With the start the permission is used up, whatever happens now.
                used = json.dumps({**limits, "allowed": False, "used": True}, ensure_ascii=False) if limits else ""
                order.update(state="started", limits=used)
                _set(db, order, "started", limits=used, lease_until=_stamp(now + timedelta(seconds=LEASE_SECONDS)))
                return job, order
            else:
                order.update(state="preparing", owner=PROCESS)
                _set(db, order, "preparing", owner=PROCESS, lease_until=_stamp(now + timedelta(seconds=LEASE_SECONDS)))
                return job, order
    return None


def settled_tabs(store, tabs: dict) -> dict:
    """The tabs nobody needs any more. After a press it may still ask the person for something, so that one stays."""
    with store.connection() as db:
        states = {row["id"]: row["state"] for row in db.execute(
            f"SELECT id,state FROM live_tracker_orders WHERE id IN ({','.join('?' * len(tabs))})", tuple(tabs))}
    return {ident: tab for ident, tab in tabs.items() if states.get(ident) not in {"offered", "chosen", "started", "unclear"}}


def renew(store, order, now: datetime) -> None:
    with store.connection() as db:
        db.execute("UPDATE live_tracker_orders SET lease_until=? WHERE id=? AND state=?",
                   (_stamp(now + timedelta(seconds=LEASE_SECONDS)), order["id"], order["state"]))


def stop_checker(store, order):
    """Whether the person stopped this while the price is looked up."""
    seen = {"at": 0.0, "stop": False}

    def stopped() -> bool:
        if not seen["stop"] and time.monotonic() - seen["at"] >= 1:
            with store.connection() as db:
                current = get(db, order["tracker_id"])
            seen.update(at=time.monotonic(), stop=current is None or (current["id"], current["state"]) != (order["id"], order["state"]))
        return seen["stop"]

    return stopped


def finish(store, order, result: dict, now: datetime) -> bool:
    """Save how this part ended, with its message. False if the person was faster, so that the tab can be closed."""
    with store.connection() as db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT payload FROM live_trackers WHERE id=?", (order["tracker_id"],)).fetchone()
        current = get(db, order["tracker_id"])
        if row is None or current is None or (current["id"], current["state"]) != (order["id"], order["state"]):
            return False
        _end(store, db, json.loads(row[0]), current, result, now)
        return True


def _end(store, db, job, order, result, now) -> None:
    until = None
    if result["state"] == "offered":
        from nullion.chat_text import render_user_message

        until, limits = now + timedelta(seconds=OFFER_SECONDS), json.loads(order["limits"]) if order["limits"] else None
        if limits and limits["allowed"]:
            over, why = _over(limits, job, result["card"], now), result["card"]["why"]
            # None says that nobody looked. Only a finished look can clear it.
            result["card"]["why"] = list(dict.fromkeys([*over, *(why or ())])) or (
                ["I hadn't checked everything on the page."] if why is None else [])
            if not result["card"]["why"]:
                # The limits are the person's yes. No card, and the same way from here on.
                _set(db, order, "chosen", tab=result["tab"], card=json.dumps(result["card"], ensure_ascii=False), valid_until=_stamp(until),
                     lease_until=_stamp(now + timedelta(seconds=START_WITHIN_SECONDS)))
                return
        text = render_user_message(_card(job, order, result, until))
        _set(db, order, "offered", tab=result["tab"], card=json.dumps(result["card"], ensure_ascii=False), text=text,
             valid_until=_stamp(until))
    else:
        _set(db, order, result["state"], tab="")
        text = _outcome(job, order, result)
    # A card that comes too late would offer what is over.
    _notice(store, db, order, text, now, until=until)


def _card(job, order, result, until):
    from nullion.chat_text import UserMessage
    from nullion.live_tracking import local_time

    said = result["card"]["said"]
    rows = [f"{name}: {said[role]}" for role, name in (("item", "Item"), ("number", "Number"), ("address", "Address"), ("payment", "Paid with"))
            if said.get(role)]
    rows += [f"I couldn't find {what} on the page." for role, what in (("address", "an address"), ("payment", "the way of paying")) if not said.get(role)]
    rows += result["card"]["notes"]
    if why := result["card"].get("why"):
        rows = ["I didn't buy it with your limits: " + " ".join(why), *rows]
    # In the shop's own words, because the same rule also covers a button that cancels or subscribes.
    rows.append(f"With your 1 I press this button of the shop once: “{result['card']['control']}”")
    if box := result["card"].get("box"):
        rows.append("With your 1 I also tick this box of the shop: “" + _spaces(box["text"]) + "”"
                    + "".join(f"\n{_spaces(link['text'])[:80]}: {link['url']}" for link in box["links"]))
    return UserMessage(title=f"Buy this now? {job['name']}", kind="update", summary=f"Total: {said['total']}",
                       paragraphs=(f"You asked for: {order['item']}", *rows, f"Shop: {result['card']['page_url']}", "Reply with a number:"),
                       choices=(f"Buy now for {said['total']}.", "Don't buy, leave it in the cart."),
                       footer=f"This counts until {local_time(_stamp(until))}. If anything changed by then, I order nothing.")


def _outcome(job, order, result):
    from nullion.chat_text import UserMessage

    rows = [result["reason"]] if result.get("reason") else []
    if result["state"] == "bought":
        title, summary = "Ordered", result["summary"]
        card, limits = json.loads(order["card"]), json.loads(order["limits"]) if order["limits"] else None
        rows = [f"Total: {card['said']['total']}"]
        if limits and not order["text"]:
            rows.append(f"Your limit was {limits['max']}. It is used up, so I buy nothing more.")
        if box := card.get("box"):
            rows.append("I ticked this box of the shop for it: “" + _spaces(box["text"]) + "”"
                        + "".join(f"\n{_spaces(link['text'])[:80]}: {link['url']}" for link in box["links"]))
    elif result["state"] == "unclear":
        title = "Please check your orders"
        summary = "I pressed the order button once and can't tell whether the order went through."
        rows += ["Please check your orders before you buy it yourself. I press nothing more there."]
    elif result["state"] == "not_bought":
        title, summary = "Nothing was ordered", f"I didn't order this: {order['item']}."
        rows += [*(f"“{row['was']}” is now {'“' + row['now'] + '”' if row['now'] else 'gone'}." for row in result.get("changed") or ()),
                 "It may still be in the cart."]
    else:
        title, summary = "Please finish the order yourself", f"This is in the cart, but I can't offer you the order here: {order['item']}."
        rows += ["Nothing was ordered."]
    return UserMessage(title=f"{title}: {job['name']}", kind="update" if result["state"] == "bought" else "warning", summary=summary,
                       paragraphs=(*rows, order["url"]))


def _invocation(job, order, *, tab=None):
    """The visit gets the item and the cart, never the person's message, a page's text or the match."""
    from nullion.preferences import build_request_time_context, load_preferences
    from nullion.tools import ToolInvocation

    scope = f"live-tracker-order:{order['id']}"
    goal = f"Find the last page before the order for this cart: {order['item']}."
    return ToolInvocation(f"order-{order['id']}", "browser_run_task", job["principal_id"], {
        "task": (goal + " Open the cart and go on to the page that shows the total to pay and the button that orders. Stop there "
                 "and report. Never use the button that orders. Change nothing in the cart, choose no extras and fill in nothing. Stop if "
                 "the site asks for a sign-in, a code, personal or payment details, or a check that a human is there."),
        "url": order["cart_url"] or order["url"], "execution_kind": "adaptive_interaction", "max_steps": MAX_STEPS,
        "interaction_reason": "The user wants to see the final price, and only controls of the shop lead there.",
    }, capsule_id=scope, flow_context={
        "flow_kind": "live_tracker", "conversation_id": order["conversation_id"], "request_id": scope,
        "browser_session_owner": scope, "browser_session_scope": scope, "_planned_browser_steps": "supplied",
        "user_request": goal, "request_time_context": build_request_time_context(load_preferences()),
        "_scheduled_alert_read_existing_permissions_only": True,
        # Only this lets the browser press the button of that one tab. The order is saved as started before.
        **({"_order_press": {"tab": tab}} if tab else {}),
    })


def _site(url) -> str:
    return (urlsplit(str(url or "")).hostname or "").removeprefix("www.")


def work(job, order, *, registry, runtime_store, model_client, stopped) -> dict:
    """Look up the final price, or carry out the order. The state says which."""
    browser = registry.get_resumable_resource("browser_plugin")
    if order["state"] == "started":
        return _place(job, order, browser, model_client)
    try:
        return _prepare(job, order, browser, registry, runtime_store, model_client, stopped)
    finally:
        registry.run_cleanup_hooks(scope_id=f"live-tracker-order:{order['id']}")


def close(registry, tab) -> None:
    try:
        registry.get_resumable_resource("browser_plugin").close_order(tab)
    except Exception:
        log.warning("Could not close the tab of an order", exc_info=True)


def _prepare(job, order, browser, registry, runtime_store, model_client, stopped) -> dict:
    from nullion.research_budget import separate_allowance
    from nullion.runtime import invoke_tool_with_boundary_policy
    from nullion.tools import tool_execution_cancellation_scope

    def no_card(reason):
        return {"state": "void", "reason": reason}

    invocation = _invocation(job, order)
    with separate_allowance(), tool_execution_cancellation_scope(stopped):
        visit = invoke_tool_with_boundary_policy(runtime_store, invocation, registry=registry)
    pages = [str(page.get("source_url") or "") for page in (visit.output or {}).get("captured_documents") or () if isinstance(page, dict)]
    if not pages or _site(pages[-1]) != _site(order["url"]):
        return no_card("I couldn't get to a last page of this shop.")
    # The browser itself looks for the one button that says it orders. The visit never touches it.
    page = browser.prepare_order(invocation, pages[-1])
    seen = page.output if isinstance(page.output, dict) else {}
    if page.status != "completed":
        return no_card("The shop's last page couldn't be opened and checked.")
    try:
        card = _read(order, seen, model_client)
        limits = json.loads(order["limits"]) if order["limits"] else None
        if isinstance(card, dict) and limits and limits["allowed"] and not _over(limits, job, card, datetime.now(timezone.utc)):
            card["why"] = _not_clear(limits, card, _places(seen), seen.get("boxes") or (), seen.get("choices"), model_client)
    except Exception:
        log.warning("Could not read the last page of an order", exc_info=True)
        card = "I couldn't read the shop's last page."
    if isinstance(card, str):
        close(registry, seen["order_tab"])
        return no_card(card)
    return {"state": "offered", "tab": seen["order_tab"], "card": card}


def _places(seen) -> list[dict]:
    """The page's places. An address or way of paying that isn't chosen is no fact about this order, and neither is a line that is crossed out as a whole."""
    return [row for row in seen["places"] if not row.get("struck") and row.get("chosen") is not False]


def _read(order, seen, model_client):
    """What the card shows, or why there is none. The model names the places, and the code proves each against the page."""
    from nullion.live_tracking import evaluate_semantic
    from nullion.item_values import _MONEY, _amounts, plain

    if seen.get("truncated") or seen.get("payment_field_empty") is not False:
        return ("The shop's last page still asks for payment details." if seen.get("payment_field_empty")
                else "I couldn't read the shop's last page in full.")
    if seen["button"].get("why") not in ORDERS or not _spaces(seen["button"].get("control")):
        return "I couldn't tell which button orders."
    boxes = [box for box in seen.get("boxes") or () if box.get("required") and not box.get("checked")]
    if len(boxes) > 1:
        return "The shop wants more than one box ticked, and that is for you to decide."
    if boxes and (boxes[0].get("cut") or not _spaces(boxes[0]["text"])):
        return "The shop wants a box ticked whose text I couldn't read in full."
    places = _places(seen)
    selected, others, unknown = _selections(seen.get("choices") or ())
    states = {"selected": selected, "not_selected": others} if (selected or others) and len(selected) + len(others) <= MOST_CHOICES else {}
    answer = evaluate_semantic({"kind": "semantic", "history_mode": "current", "instruction": (
        "This is the last page of a shop before an order. Match only if the order holds exactly this and nothing else, in this variant "
        f"and number: {order['item']}. One exception: a thing that the shop gives away with it is fine, such as a poster, if it costs nothing now "
        "and later and asks nothing of the buyer. A free trial, a membership, an insurance or something to send back or pay later is no such gift. " + (STATES + "What stands in 'not_selected' isn't in the order. " if states else "") + "It must be one single payment, no subscription, trial, instalment, deposit or bid, and the page must "
        "show the total to pay. For a match, cite one evidence entry for each of these that the page shows, with kind=quote, a pointer like "
        "/places/3/text and an extra key role: total (the final amount to pay, with its currency), item, number (how many), price_each (the price of one), "
        "cost (each other line that is added to the total), address (where it is sent, or the e-mail for tickets), payment (the chosen way of "
        "paying). Cite the smallest place that shows it, and none with a clock that counts down. total and item are required. If several addresses or ways of paying are offered and none is chosen, it is no match.")},
        [{"places": [{key: row[key] for key in ("label", "text") if row.get(key)} for row in places], **states}], model_client)
    if answer.status != "matched":
        return "The shop's last page doesn't clearly show just this item with its total."
    cited: dict[str, dict] = {role: {} for role in ROLES}
    for row in answer.match_evidence:
        place = re.fullmatch(r"/places/(\d+)/text", str(row.get("pointer")))
        if place and row.get("role") in cited:
            # The whole place, not the part that was quoted: "$89" can be cut out of "$890.00".
            cited[row["role"]][int(place[1])] = _spaces(places[int(place[1])]["text"])

    def prices(role):
        return [_amounts(plain(text)) for text in cited[role].values()]

    totals = prices("total")
    if len(totals) != 1 or len(totals[0]) != 1 or not cited["item"]:
        return "The shop's last page shows no clear total."
    [(currency, total)] = totals[0]
    parts = [*prices("price_each"), *prices("cost")]
    if any(len(part) != 1 or next(iter(part))[0] != currency for part in parts):
        return "I couldn't check the total of the shop's last page."
    numbers = {int(number) for text in cited["number"].values() for number in re.findall(r"\d+", _MONEY.sub(" ", plain(text)))}
    count = numbers.pop() if len(numbers) == 1 else None
    named = sum(next(iter(part))[1] for part in prices("price_each")) * (count or 1) + sum(next(iter(part))[1] for part in prices("cost"))
    if total < named:
        return "The total of the shop's last page is lower than its parts, so I can't be sure of it."
    # A subtotal can look like the total. Whatever is higher stands on the card in the page's own words.
    higher = list(dict.fromkeys(_spaces(row["text"])[:120] for row in places if any(
        amount > total for amount in {*(amount for unit, amount in _amounts(plain(row["text"])) if unit == currency), *_decimals(row["text"])})))
    notes = [f"The page also shows this higher amount: “{text}”." for text in higher[:3]]
    note = f"I couldn't see what {format(total - named, 'f')} {currency} of the total is for." if (
        count and prices("price_each") and total != named) else ""
    if note or not parts:
        notes.append(note or "I couldn't see what the total is made of.")
    notes += [f"I can't tell whether this is selected on the page: “{words[:120] or 'a choice without a text'}”." for words in unknown[:3]]

    def kept(box):
        return {key: box.get(key) or ([] if key == "links" else "") for key in ("place", "text", "links", "cut")}

    ticked = [kept(box) for box in seen.get("boxes") or () if box.get("checked")]
    notes += [f"The shop has already ticked this box: “{_spaces(box['text'])[:200] or 'a box without a text'}”." for box in ticked]
    said = {role: ", ".join(texts.values()) for role, texts in cited.items() if texts}
    if "payment" in said:
        said["payment"] = re.sub(r"\d(?=(?:[ -]?\d){4})", "•", said["payment"])
    places_shown = [{"place": places[at]["place"], "text": places[at]["text"]} for at in sorted({at for rows in cited.values() for at in rows})]
    # A sign can stand for several currencies. If the page names a second one, the person decides.
    texts, exact = [f"{row.get('label') or ''} {row['text']}" for row in places], _currency(next(iter(cited["total"].values())))
    exact = exact if _codes(next(iter(cited["total"].values()))) else _currency(next(iter(cited["total"].values())), texts)
    mixed = any(map(_unknown_sign, texts)) or any(unit != currency for text in texts for unit, _ in _amounts(plain(text))) or bool({code for text in texts for code in _codes(text)} - {exact})
    # The model may leave a line out, such as an insurance. So every amount of the page has to be the total, a part of it or their sum.
    each, costs = [next(iter(part))[1] for part in prices("price_each")], [next(iter(part))[1] for part in prices("cost")]
    known = {0, total, *(price * (count or 1) for price in each), sum(each) * (count or 1), *costs, named}
    # "2 tickets $40" may be the price of both. Then another line of $40 would hide in 2 x $40, so a second one of them is open.
    # The same goes for an amount that was named twice, such as a ticket that the page shows in two places.
    lines = {at: next(iter(_amounts(plain(text))))[1] for role in ("price_each", "cost") for at, text in cited[role].items()}
    known -= {price for price in [*each, *costs] if [*each, *costs].count(price) > 1}
    twice = len({*cited["price_each"], *cited["cost"], *cited["total"]}) < len(each) + len(costs) + 1  # One line in two roles.
    uncited = list(dict.fromkeys(_spaces(row["text"])[:120] for at, row in enumerate(places) if (
        {amount for _, amount in _amounts(plain(row["text"]))} | _decimals(row["text"])) - known - {lines.get(at)}))
    facts = {"mixed": mixed, "count": count, "currency": exact, "uncited": uncited, "total": str(total), "higher": higher, "unexplained": twice or total != named}
    return {"said": said, "facts": facts, "notes": notes, "why": None, "shown": places_shown, "page_url": seen["page_url"], "control": seen["button"]["control"],
            "box": kept(boxes[0]) if boxes else None, "ticked": ticked}


def _place(job, order, browser, model_client) -> dict:
    from nullion.live_tracking import evaluate_semantic

    card = json.loads(order["card"])
    done = browser.place_order(_invocation(job, order, tab=order["tab"]), order["tab"], card["shown"], (card["box"] or {}).get("place"),
                               **({} if order["text"] else {"whole": True}))
    output = done.output if isinstance(done.output, dict) else {}
    if output.get("pressed") is False:
        changed = [{"was": _spaces(row.get("was"))[:120], "now": _spaces(row.get("now"))[:120]} for row in (output.get("changed") or ())[:4]]
        return {"state": "not_bought", "changed": changed, "reason": (
            "The shop's page has changed since I checked it:" if changed else
            "Another address, way of paying or other choice is selected on the shop's page now." if output.get("reason") == "choice_changed" else "The shop's page was no longer the same or couldn't be checked again, so I didn't press the button.")}
    page = output.get("page") or {}
    # The browser answered such a question with no. It can also be a plain notice, so only the page decides.
    asked = "".join(f"The shop asked “{_spaces(text)[:300]}”, and I didn't agree. The order was probably not placed. "
                    for text in (output.get("asked") or ())[:2])
    text = str(page.get("text") or "")
    if output.get("other_site") or output.get("other_tab") or page and _site(page.get("page_url")) != _site(card["page_url"]):
        return {"state": "unclear", "reason": asked + "The shop went on to another page, such as one for the payment or of the bank. There may be "
                                                      "an open, unpaid order. I pressed nothing there."}
    if output.get("pressed") is not True or not text:
        return {"state": "unclear", "reason": asked}
    seen = evaluate_semantic({"kind": "semantic", "history_mode": "current", "instruction": (
        "Match only if this page itself confirms that the order was placed, with an order number or a clear confirmation. A page that still "
        f"asks for something, or offers to order, is no proof. The order: {order['item']}. Name the order number in the summary.")},
        [{"title": page.get("title") or "", "address": page.get("page_url") or "", "text": text[:16_000]}], model_client)
    return {"state": "bought", "summary": seen.summary} if seen.status == "matched" else {
        "state": "unclear", "reason": asked or "The page after it shows no confirmation. The shop may be asking for one more step."}
