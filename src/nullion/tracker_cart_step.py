"""One step after a live tracker's match: put the named item in the cart, once.

Some sites have no cart button, only one like "Buy tickets" that leads to the cart. `press_guard.py` holds such a
button. For one step and one press it may let it through, but only after the person's own yes: the number of an option,
as the answer to exactly this question (`press` is `yes` or `no`).

The tracker only reads. When its condition comes true, the alert goes out first. Then this step runs a single time
through the website worker, with its usual limits for buying, booking, sign-ins and approvals. A second message says
how it ended. Whatever happens after the start, nothing starts it again, because a second try could add the item twice.

States: `needs_yes` and `waiting` before the match, `due` after it, `started` during the only try, and then `done`,
`not_done`, `unclear` or `canceled`. Only words of the person create a step or give the yes, and one message of theirs
starts at most one try.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
from http.client import HTTPException
import json
import logging
import time
import urllib.request
from urllib import robotparser
from urllib.parse import urlsplit, urlunsplit
from uuid import uuid4

from nullion import tracker_order

log = logging.getLogger(__name__)

NOTICE_KIND = "cart_step"
# The alert goes first. A chat that can't be reached holds the step up only this long.
ALERT_HEAD_START_SECONDS = 20
# A later try would act on an old match.
START_WITHIN_SECONDS = 300
# A run that is still alive renews this with every tick. Without that, it was cut off.
STEP_LEASE_SECONDS = 120
MAX_STEPS = 20
MAX_ROBOTS_BYTES = 500_000
MAX_PAGE_CHARS = 16_000

LIMITS = "The cart is on the computer Nullion runs on. I stop before paying, and I try only once."
CART_BUTTON_ONLY = "I press only a button for the cart, never one that buys or reserves."
PRESS_ALLOWED = ("If the page has no cart button, I may press one button like “Buy tickets” once, but only if what it sends "
                 "clearly changes just the cart.")
PRESS_QUESTION = ("If the page has no cart button, may I press one button like “Buy tickets” once? It normally leads to the "
                  "cart. If what it sends isn't clearly just a change of the cart, I send nothing and give you the link. "
                  "If you're signed in there with a saved card, I can't fully rule out that the shop orders at once.")

SCHEMA = {
    "type": "object",
    "properties": {
        "item": {"type": "string", "minLength": 1, "maxLength": 500,
                 "description": "What to put in the cart: the exact item, ticket type or variant, and how many. Use one if "
                                "the user named no number."},
        "url": {"type": "string", "description": "Page of the item where it can be put in the cart."},
        "asked_words": {"type": "string", "minLength": 1, "maxLength": 500,
                        "description": "Exact copy of the user's own words that ask for the cart, from their message in this chat. Keep "
                                       "their language and typos."},
        "offer_purchase": tracker_order.OFFER_SCHEMA,
        "buy_limits": tracker_order.LIMITS_SCHEMA,
    },
    "required": ["item", "url", "asked_words"],
    "additionalProperties": False,
    "description": "Only if the user asked in their own words that something is put in the cart when the condition is met. "
                   "Nullion then alerts them and tries it once. By itself it can't buy, book or reserve. Once it was tried, only a new request in the user's current "
                   "message sets up another one.",
}

TABLE = """
    CREATE TABLE IF NOT EXISTS live_tracker_cart_steps (
        tracker_id TEXT PRIMARY KEY, id TEXT NOT NULL, state TEXT NOT NULL, item TEXT NOT NULL, url TEXT NOT NULL,
        message TEXT NOT NULL, conversation_id TEXT NOT NULL, said_in TEXT NOT NULL,
        request_id TEXT NOT NULL, host_notice TEXT NOT NULL DEFAULT '',
        start_after TEXT NOT NULL DEFAULT '', start_before TEXT NOT NULL DEFAULT '',
        token TEXT NOT NULL DEFAULT '', lease_until TEXT NOT NULL DEFAULT '', stop_asked INTEGER NOT NULL DEFAULT 0,
        press TEXT NOT NULL DEFAULT '');
    CREATE TABLE IF NOT EXISTS live_tracker_cart_messages (
        conversation_id TEXT NOT NULL, request_id TEXT NOT NULL, message_hash TEXT NOT NULL,
        PRIMARY KEY (conversation_id, request_id, message_hash));
"""


class CartStepError(ValueError):
    """The step can't be saved as it was given. The tracker itself is unchanged."""


def _spaces(text) -> str:
    return " ".join(str(text or "").split())


def person_messages(invocation, runtime_store, conversation_id) -> list[dict]:
    """What the person wrote in this chat, newest first, each with its request. Text of jobs, pages and files is not theirs."""
    from nullion.tools import _flow_context_is_scheduled_task_run

    context = invocation.flow_context or {}
    now = _spaces(context.get("current_user_request"))
    if not now or _flow_context_is_scheduled_task_run(context):
        return []
    recent = getattr(runtime_store, "list_recent_requests_after_reset", None)
    earlier = recent(conversation_id, limit=12) if callable(recent) else []
    return [{"text": now, "request_id": request_id(invocation), "current": True}, *(
        {"text": text, "request_id": str(row.get("turn_id") or ""), "current": False}
        for row in reversed(earlier) if (text := _spaces(row.get("user"))))]


def answers_before(runtime_store, conversation_id, *, limit=8) -> list[dict]:
    """The answers of this chat as the person got them, newest first."""
    from nullion.turn_dispatch_choices import _as_shown

    read = getattr(runtime_store, "list_recent_conversation_events_after_reset", None)
    turns = read(conversation_id, event_type="conversation.chat_turn", limit=limit) if callable(read) else []
    return [_as_shown(runtime_store, conversation_id, turn) for turn in reversed(turns)]


def said_only_now(invocation, value) -> bool:
    """Whether the words for this step stand in the message that is being answered. Older words only repeat the saved step."""
    now = person_messages(invocation, None, "")
    return bool(now) and _spaces(value.get("asked_words")) in now[0]["text"]


def request_id(invocation) -> str:
    """The same for every call that answers one message of the person, also when the message runs a second time.

    The chat names its turn here. The capsule is new for every run, so it only stands in where there is no turn.
    """
    return (invocation.flow_context or {}).get("browser_session_scope") or invocation.capsule_id or invocation.invocation_id


def prepare(value, *, invocation, runtime_store, conversation_id, tracker_urls=()) -> dict:
    """Check a step before anything is saved."""
    from nullion.users import is_owner_chat, member_principal

    if not isinstance(value, dict) or any(not _spaces(value.get(key)) for key in SCHEMA["required"]):
        raise CartStepError("Give cart_step an item, a url and asked_words.")
    if member_principal(invocation.principal_id) is not None:
        raise CartStepError("Only the admin's trackers can fill a cart, because it is the admin's browser. Leave cart_step out "
                            "and tell the user that they get the alert with the link.")
    url = value["url"].strip()
    if urlsplit(url).scheme not in {"http", "https"} or not urlsplit(url).hostname:
        raise CartStepError("cart_step needs the http or https address of the item's page.")
    messages = person_messages(invocation, runtime_store, conversation_id)
    if not messages:
        raise CartStepError("A cart step can only be set up in a chat, in the user's own words.")
    words = _spaces(value["asked_words"])
    if not any(char.isalpha() for char in words):
        # A number answers a question. As a request it would replace the step, and the question would come again.
        raise CartStepError("A number is no request for the cart. If the user means yes to the question about this cart step, call "
                            "again with cart_step_confirmed=true and without cart_step.")
    # Whether the words mean a cart can't be checked here. The person sees the whole message with the step.
    said = next((message for message in messages if words in message["text"]), None)
    if said is None:
        raise CartStepError("asked_words must be an exact copy from the user's message. Their latest message is: "
                            + messages[0]["text"][:600] + " If they did not ask for the cart, leave cart_step out.")
    try:
        limits = tracker_order.read_limits(value.get("buy_limits"), datetime.now(timezone.utc))
    except ValueError as exc:
        raise CartStepError(str(exc)) from exc
    offer = value.get("offer_purchase") is True or limits is not None
    if offer and not is_owner_chat(conversation_id, None):
        raise CartStepError("An order can only be offered in the admin's private chat. Leave offer_purchase and buy_limits out and tell the user that "
                            "the item only goes in the cart.")
    robots: dict[str, str] = {}
    refused = None
    for address in dict.fromkeys([url, *tracker_urls]):
        origin = urlunsplit((*urlsplit(address)[:2], "", "", ""))
        if origin not in robots:
            robots[origin] = robots_text(origin)
        if not robots_allow(robots[origin], address):
            refused = address
            break
    return {"id": uuid4().hex, "state": "needs_yes" if refused else "waiting", "item": _spaces(value["item"]),
            "url": url, "message": said["text"], "conversation_id": conversation_id, "said_in": said["request_id"],
            "said_now": said["current"], "offer_purchase": offer, "buy_limits": limits, "request_id": request_id(invocation),
            "host_notice": urlsplit(refused).hostname if refused else ""}


def permission_note(step, *, principal_id, registry, runtime_store) -> str:
    """Say at setup if the site still needs a yes. After the match nobody may be there to give it."""
    from nullion.runtime import tool_runs_without_asking

    if (not step or step["state"] not in {"needs_yes", "waiting"} or runtime_store is None
            or tool_runs_without_asking(runtime_store, _invocation({"principal_id": principal_id}, step), registry=registry)):
        return ""
    return (f"Right now Nullion may not use {urlsplit(step['url']).hostname} without asking you. Unless you allow that for good "
            "before then, you only get the alert.")


def robots_text(origin: str) -> str:
    """The site's own rules for programs, or nothing if there are none to tell the person about."""
    from nullion.tools import _build_web_fetch_opener

    request = urllib.request.Request(origin + "/robots.txt", headers={"User-Agent": "Nullion"})
    try:
        with _build_web_fetch_opener().open(request, timeout=3) as response:
            return response.read(MAX_ROBOTS_BYTES).decode("utf-8", "replace")
    except (OSError, ValueError, HTTPException):
        return ""  # No such file, or not readable now.


def robots_allow(text: str, url: str) -> bool:
    """Whether the rules let programs open this page. The site's terms of use are not read."""
    # The parser ends a group at an empty line, but by the standard a group goes on until the next user agent.
    lines = [line for row in text.splitlines() if (line := row.split("#", 1)[0].strip())]
    rules = robotparser.RobotFileParser()
    rules.parse(lines)
    return rules.can_fetch("Nullion", url)


def _stamp(value: datetime) -> str:
    from nullion.live_tracking import timestamp

    return timestamp(value)


def get(db, ident) -> dict | None:
    row = db.execute("SELECT * FROM live_tracker_cart_steps WHERE tracker_id=?", (ident,)).fetchone()
    if row is None:
        return None
    return {**dict(row), "offer_purchase": tracker_order.wanted(db, ident), "buy_limits": tracker_order.limits_of(db, ident),
            "purchase_over": (tracker_order.get(db, ident) or {}).get("state") == "void"}


def public(step: dict | None) -> dict | None:
    if not step:
        return None
    limits = step.get("buy_limits")
    return {**{key: step[key] for key in ("state", "item", "url")}, **({"offer_purchase": True} if step.get("offer_purchase") else {}),
            **({"buy_limits": {"count": limits["count"], "max_total": limits["max"], "until": limits["until"], "not_to_buy": limits["not_to_buy"],
                               "confirmed": limits["allowed"]}} if limits else {})}


def _message_hash(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def _keeps(db, ident, step) -> bool:
    """Whether the saved step stays as it is. Raises if this one may not replace it.

    A model can send the saved step again with every change of the tracker. That is no new request.
    """
    current = get(db, ident)
    if current and current["state"] in {"due", "started"}:
        raise CartStepError("The cart step is running right now. Wait for its result.")
    ended = current is not None and current["state"] in {"done", "not_done", "unclear"}
    canceled = current is not None and current["state"] == "canceled"
    if ended and current["request_id"] == step["request_id"]:
        return True
    same = current is not None and (current["item"], current["url"]) == (step["item"], step["url"])
    if same and not step["said_now"]:
        return True
    # The words of a message count once. After that, the person has to ask again.
    used = db.execute("SELECT 1 FROM live_tracker_cart_messages WHERE conversation_id=? AND (request_id=? OR ? AND message_hash=?)",
                      (step["conversation_id"], step["said_in"], not step["said_now"], _message_hash(step["message"]))).fetchone()
    if used or (ended or canceled) and not step["said_now"]:
        raise CartStepError("Those words were already used or withdrawn. A new cart step needs a new request in the user's "
                            "current message. If they did not ask again, leave cart_step out.")
    return False


def check(db, ident, step: dict) -> None:
    """Raise now if `save` would refuse this step."""
    _keeps(db, ident, step)


def save(db, ident, step: dict) -> bool:
    """Replace the step of a tracker, and say whether anything changed. The caller holds the write transaction."""
    if _keeps(db, ident, step):
        return False
    keys = ("id", "state", "item", "url", "message", "conversation_id", "request_id", "host_notice")
    db.execute("DELETE FROM live_tracker_cart_steps WHERE tracker_id=?", (ident,))
    db.execute(f"INSERT INTO live_tracker_cart_steps(tracker_id,said_in,{','.join(keys)}) VALUES ({','.join('?' * (len(keys) + 2))})",
               (ident, step["said_in"], *(step[key] for key in keys)))
    tracker_order.want(db, ident, step)
    return True


def open_question(step) -> bool:
    return step["state"] == "needs_yes" or step["state"] == "waiting" and not step["press"]


def options(step) -> int:
    return 3 if step["state"] == "needs_yes" or step.get("buy_limits") else 2


def asks(step, reply) -> bool:
    """Whether that answer showed the open question of this step, with this item. Nobody can answer what they didn't see."""
    from nullion.chat_text import render_user_message

    def plain(text):
        return _spaces(render_user_message(text))
    return bool(step) and open_question(step) and plain(_set_up(step)) in plain(str(reply or ""))


def something_newer_asks(runtime_store, conversation_id, asking, steps, number=None) -> bool:
    """Whether a card or notice below that answer can take the person's answer. Not all of them are turns of the chat.

    With a number, a list counts only if it has that number. Words can answer any of them.
    """
    from nullion.approval_context import approval_belongs_to_conversation
    from nullion.approvals import ApprovalStatus
    from nullion.chat_store import get_chat_store
    from nullion.markdown_tables import markdown_numbered_groups

    try:
        # The chat history saves whole seconds. The answer itself stands there too, and it is told apart by its question.
        asked_at = datetime.fromisoformat(asking["created_at"]).replace(microsecond=0)
        newer = [row for row in get_chat_store().load_messages(conversation_id, limit=32)
                 if row.get("role") == "bot" and datetime.fromisoformat(row["created_at"]) >= asked_at
                 and (row.get("metadata") or {}).get("runtime_turn_id") != asking.get("turn_id")
                 and not all(asks(step, row.get("text")) for step in steps)]
        return any(number is None or number in group
                   for row in newer for group in markdown_numbered_groups(str(row.get("text") or ""))[0]) or any(
            approval.status is ApprovalStatus.PENDING and approval.created_at >= asked_at
            and approval_belongs_to_conversation(runtime_store, approval, conversation_id) for approval in runtime_store.list_approval_requests())
    except (KeyError, TypeError, ValueError):
        return True  # Without a time nobody can tell which came last.


def open_questions(db, conversation_id, now: datetime) -> list[dict]:
    """The open questions of the trackers in this chat that still run."""
    rows = db.execute("SELECT s.* FROM live_tracker_cart_steps s JOIN live_trackers t ON t.id=s.tracker_id WHERE s.conversation_id=? "
                      "AND (s.state='needs_yes' OR s.state='waiting' AND s.press='') AND json_extract(t.payload,'$.state') IN ('active','blocked') "
                      "AND json_extract(t.payload,'$.expires_at')>?", (conversation_id, _stamp(now)))
    return [get(db, row["tracker_id"]) for row in rows]


def confirm(db, ident, request_id) -> None:
    """The person's yes in words to a site that wants no programs. It has to come in a later message than the question.

    Words never allow the press of a button like "Buy tickets". That question is asked next, and only its number counts.
    """
    step = get(db, ident)
    if step is None or step["state"] not in {"needs_yes", "waiting"}:
        raise CartStepError("No cart step of this tracker is waiting for a yes.")
    if step.get("buy_limits") and not step["press"]:
        raise CartStepError("Only the user's own number in answer to the question about these limits counts.")
    if step["state"] == "needs_yes":
        if step["request_id"] == request_id:
            raise CartStepError("Ask the user first and wait for their answer. Nothing was changed.")
        db.execute("UPDATE live_tracker_cart_steps SET state='waiting' WHERE tracker_id=?", (ident,))


def answer(db, step, option: int) -> None:
    """Save the person's own number. No model reads or gives this answer, and it counts only for this step."""
    if step.get("buy_limits"):
        if option == 3:
            cancel(db, step["tracker_id"])
            return
        tracker_order.allow(db, step["tracker_id"], option == 1)
        db.execute("UPDATE live_tracker_cart_steps SET state='waiting',press=? WHERE tracker_id=?",
                   ("yes" if option == 1 else "no", step["tracker_id"]))
        return
    if step["state"] == "needs_yes" and option == 3:
        cancel(db, step["tracker_id"])
        return
    db.execute("UPDATE live_tracker_cart_steps SET state='waiting',press=? WHERE tracker_id=?",
               ("yes" if option == 1 else "no", step["tracker_id"]))


def cancel(db, ident, *, states=("needs_yes", "waiting", "due")) -> None:
    db.execute(f"UPDATE live_tracker_cart_steps SET state='canceled' WHERE tracker_id=? AND state IN "
               f"({','.join('?' * len(states))})", (ident, *states))
    tracker_order.withdraw(db, ident)


def matched(db, ident, now: datetime) -> str:
    """Release the step in the transaction that records the match. Returns the sentence for the alert."""
    step = get(db, ident)
    if step is None or step["state"] not in {"needs_yes", "waiting"}:
        return ""
    if step["state"] == "needs_yes":
        cancel(db, ident)
        return "I put nothing in the cart, because I didn't have your yes for this site yet."
    db.execute("UPDATE live_tracker_cart_steps SET state='due',start_after=?,start_before=? WHERE tracker_id=?",
               (_stamp(now + timedelta(seconds=ALERT_HEAD_START_SECONDS)),
                _stamp(now + timedelta(seconds=START_WITHIN_SECONDS)), ident))
    return f"I'm now trying once to put this in the cart: {step['item']}. I'll tell you how it went."


def ask_to_stop(db, ident) -> None:
    """The person stopped the tracker. A try that is running ends as soon as the website worker looks up."""
    if tracker_order.limits_of(db, ident):
        # The yes to one button like "Buy tickets" was part of the yes to buy, so it ends with it.
        db.execute("UPDATE live_tracker_cart_steps SET press='' WHERE tracker_id=? AND state='waiting'", (ident,))
    cancel(db, ident, states=("due",))
    db.execute("UPDATE live_tracker_cart_steps SET stop_asked=1 WHERE tracker_id=? AND state='started'", (ident,))


def condition_changed(db, ident, matcher) -> None:
    """The match belongs to the old condition, so the step waits for a match of the new one."""
    db.execute("UPDATE live_tracker_cart_steps SET state='waiting' WHERE tracker_id=? AND state='due'", (ident,))
    if tracker_order.condition_changed(db, ident, matcher):
        db.execute("UPDATE live_tracker_cart_steps SET press='' WHERE tracker_id=? AND state='waiting'", (ident,))


def explain(step: dict | None, note: str = "") -> str:
    """What is set up, in words for the person, with the message of theirs that it comes from."""
    said = _set_up(step)
    if said and step["state"] in {"waiting", "needs_yes"}:
        message = step["message"] if len(step["message"]) <= 300 else step["message"][:299] + "…"
        return "\n\n".join(filter(None, [f"You wrote: “{message}”", said, note]))
    return said


def _set_up(step):
    if step and step["state"] in {"due", "started"}:
        return "The one try to fill the cart has already begun. I'll tell you how it went."
    if step and step["state"] == "waiting":
        set_up = f"When the condition is met, I alert you and then try to put this in the cart: {step['item']}. {LIMITS}"
        limits = step.get("buy_limits")
        if limits and limits["allowed"]:
            return (f"I alert you, put this in the cart and buy it: {step['item']}.\n\n{tracker_order.limits_text(limits)}\n\n"
                    f"{tracker_order.LIMITS_RULES} {tracker_order.LIMITS_TERMS}")
        if limits and not step["press"]:
            return _question(step)
        if step.get("offer_purchase"):
            set_up += " " + tracker_order.WITH_THE_CART
        elif step.get("purchase_over"):
            set_up += " I no longer buy it or offer the order, because the tracker was stopped. Tell me if you want that again."
        return f"{set_up} {PRESS_ALLOWED if step['press'] == 'yes' else CART_BUTTON_ONLY}" + (
            "" if step["press"] else f"\n\n{_question(step)}")
    return _question(step) if step and step["state"] == "needs_yes" else ""


def _question(step):
    offer = f" {tracker_order.WITH_THE_CART}" if step.get("offer_purchase") else ""
    if limits := step.get("buy_limits"):
        site = (f"{step['host_notice']} asks programs like me to stay away from this page. If it notices, it may block you or your account.\n\n"
                if step["state"] == "needs_yes" else "")
        return (f"May I buy this for you without asking again: {step['item']}?\n\nShop: {urlsplit(step['url']).hostname}\n\n"
                f"{tracker_order.limits_text(limits)}\n\n{tracker_order.LIMITS_RULES}\n\n{tracker_order.LIMITS_TERMS}\n\n{tracker_order.LIMITS_PRESS}\n\n{site}"
                f"Reply with a number:\n\n{tracker_order.LIMITS_OPTIONS}")
    if step["state"] != "needs_yes":
        return f"{PRESS_QUESTION} Reply with a number:\n\n1. Yes, one such button once.\n2. No, only a cart button."
    return (f"{step['host_notice']} asks programs like me to stay away from this page. If it notices, it may block you "
            f"or your account. Should I still try once to put this in the cart there: {step['item']}? {LIMITS}{offer}\n\n"
            f"{PRESS_QUESTION} Reply with a number:\n\n1. Yes, try it, also with one such button.\n"
            "2. Yes, try it, but only with a cart button.\n3. No, only alert me.")


# The run itself. The store below owns every change of state.

def claim(store, now: datetime) -> tuple[dict, dict] | None:
    """Mark one due step as started, before anything is done on the website."""
    stamp = _stamp(now)
    with store.connection() as db:
        if not db.execute("SELECT 1 FROM live_tracker_cart_steps WHERE state IN ('due','started') LIMIT 1").fetchone():
            return None
        db.execute("BEGIN IMMEDIATE")
        for row in db.execute("SELECT * FROM live_tracker_cart_steps WHERE state IN ('due','started') ORDER BY start_after").fetchall():
            step = dict(row)
            job_row = db.execute("SELECT payload FROM live_trackers WHERE id=?", (step["tracker_id"],)).fetchone()
            if job_row is None:
                cancel(db, step["tracker_id"], states=("due", "started"))
                continue
            job = json.loads(job_row[0])
            if step["state"] == "started":
                if step["lease_until"] <= stamp:
                    _close(store, db, job, step, {"state": "unclear"}, now)
                continue
            if step["start_before"] <= stamp:
                _close(store, db, job, step, {"state": "not_done", "reason": "I couldn't start in time after the alert."}, now)
                continue
            alert_open = db.execute(
                "SELECT 1 FROM live_tracker_notifications WHERE tracker_id=? AND kind='matched' AND state IN ('pending','sending')",
                (step["tracker_id"],)).fetchone()
            if alert_open and step["start_after"] > stamp:
                continue
            step.update(state="started", token=uuid4().hex)
            for request in {step["said_in"], step["request_id"]}:
                db.execute("INSERT OR IGNORE INTO live_tracker_cart_messages VALUES (?,?,?)",
                           (step["conversation_id"], request, _message_hash(step["message"])))
            db.execute("UPDATE live_tracker_cart_steps SET state='started',token=?,lease_until=? WHERE tracker_id=?",
                       (step["token"], _stamp(now + timedelta(seconds=STEP_LEASE_SECONDS)), step["tracker_id"]))
            return job, step
    return None


def stop_checker(store, step):
    """Whether the person stopped this try. Asked often, so it looks into the store at most once a second."""
    seen = {"at": 0.0, "stop": False}

    def stopped() -> bool:
        if not seen["stop"] and time.monotonic() - seen["at"] >= 1:
            with store.connection() as db:
                row = db.execute("SELECT stop_asked FROM live_tracker_cart_steps WHERE tracker_id=? AND token=?",
                                 (step["tracker_id"], step["token"])).fetchone()
            seen.update(at=time.monotonic(), stop=row is None or bool(row[0]))
        return seen["stop"]

    return stopped


def renew(store, step, now: datetime) -> None:
    with store.connection() as db:
        db.execute("UPDATE live_tracker_cart_steps SET lease_until=? WHERE tracker_id=? AND token=? AND state='started'",
                   (_stamp(now + timedelta(seconds=STEP_LEASE_SECONDS)), step["tracker_id"], step["token"]))


def finish(store, step, result: dict, now: datetime) -> bool:
    with store.connection() as db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT payload FROM live_trackers WHERE id=?", (step["tracker_id"],)).fetchone()
        current = get(db, step["tracker_id"])
        if row is None or current is None or (current["state"], current["token"]) != ("started", step["token"]):
            return False
        _close(store, db, json.loads(row[0]), step, result, now)
        return True


def _close(store, db, job, step, result, now) -> None:
    """End the step for good, with its message in the same transaction."""
    db.execute("UPDATE live_tracker_cart_steps SET state=?,token='',lease_until='' WHERE tracker_id=?",
               (result["state"], step["tracker_id"]))
    if tracker_order.after_cart(db, step, result):
        result = {**result, "offer": True}
    store._notice(db, job, NOTICE_KIND, _result_message(job, step, result), now, notice_id=f"{job['id']}:{NOTICE_KIND}:{step['id']}")


def _result_message(job, step, result):
    from nullion.chat_text import UserMessage

    where = "The cart is in the browser on the computer Nullion runs on."
    if result["state"] == "done":
        title, summary = "In the cart", result["summary"]
        rows = [("The shop's page is open there now, so you can go to the cart." if result.get("opened") else
                 "Nullion's browser runs hidden there, so you can't see this cart." if result.get("hidden") else
                 "I couldn't open the shop's page there for you."),
                "Many shops hold a cart only for a short time. " + (
                    f"I pressed “{result['pressed']}” once to get there and paid nothing." if result.get("pressed") else
                    "I pressed nothing that buys or reserves.")]
        rows = [where + " " + rows[0], rows[1], *(["I'm now looking up the final price and " + ("order it if it fits your limits." if (step.get("buy_limits") or {}).get("allowed") else "show it to you.")] if result.get("offer") else [])]
    elif result["state"] == "not_done":
        title, summary = "Not in the cart", f"I couldn't put this in the cart: {step['item']}."
        rows = [result["reason"]] if result.get("reason") else []
    else:
        title, summary = "Please check the cart", f"I can't tell whether this is in the cart: {step['item']}."
        rows = [where, *([result["reason"]] if result.get("reason") else [])]
    return UserMessage(title=f"{title}: {job['name']}", kind="update" if result["state"] == "done" else "warning",
                       summary=summary, paragraphs=(*rows, f"Item page: {step['url']}"),
                       footer="I tried once and won't try again.")


def _invocation(job, step):
    """The one call of the website worker. It gets the item, never the person's message, the page or the match."""
    from nullion.preferences import build_request_time_context, load_preferences
    from nullion.tools import ToolInvocation

    scope = "live-tracker-step:" + step["id"]
    goal = f"Put exactly this in the cart and stop there: {step['item']}."
    return ToolInvocation("cart-" + step["id"], "browser_run_task", job["principal_id"], {
        "task": (goal + " Then open the cart, so that the page shows what "
                 "is in it. Stop if it is sold out, if another item or number would be needed, or if the site asks for a "
                 "sign-in, a queue or a check that a human is there. Fill in no personal or payment details."),
        "url": step["url"], "execution_kind": "adaptive_interaction", "max_steps": MAX_STEPS, "fills_cart": True,
        "interaction_reason": "The user asked for this item in the cart, and only controls of the page can do that.",
    }, capsule_id=scope, flow_context={
        "flow_kind": "live_tracker", "conversation_id": step["conversation_id"], "request_id": scope,
        "browser_session_owner": scope, "browser_session_scope": scope, "_planned_browser_steps": "supplied",
        "user_request": goal, "request_time_context": build_request_time_context(load_preferences()),
        # Nobody is there to answer. A card that is allowed later would start the try again, outside its record.
        "_scheduled_alert_read_existing_permissions_only": True,
        # Only this key allows the press. The step is saved as started before the call, so no second run gets it.
        **({"_one_cart_press": {"item": step["item"], "url": step["url"]}} if step.get("press") == "yes" else {}),
    })


def run(job, step, *, registry, runtime_store, model_client, stopped=None) -> dict:
    """Do the step once. Every end that isn't clear stays unclear."""
    from nullion.research_budget import separate_allowance
    from nullion.runtime import invoke_tool_with_boundary_policy
    from nullion.tools import normalize_tool_status, tool_execution_cancellation_scope

    invocation = _invocation(job, step)
    try:
        with separate_allowance(), tool_execution_cancellation_scope(stopped):
            result = invoke_tool_with_boundary_policy(runtime_store, invocation, registry=registry)
            return _judge(step, invocation, result, normalize_tool_status(result.status), registry, model_client)
    finally:
        registry.run_cleanup_hooks(scope_id=invocation.capsule_id)


def _judge(step, invocation, result, status, registry, model_client) -> dict:
    from nullion.live_tracking import evaluate_semantic

    output = result.output if isinstance(result.output, dict) else {}
    if status == "denied" or output.get("approval_id"):
        return {"state": "not_done", "reason": "Nullion is not allowed to use this website without your approval."}
    if output.get("executed") is False:
        return {"state": "not_done", "reason": "The website step could not start."}
    if status != "completed":
        return {"state": "unclear", "reason": "The website step stopped before it was finished."}
    pages = [page for page in output.get("captured_documents") or () if isinstance(page, dict)
             and str(page.get("main_document_text") or "").strip()]
    shown = "unknown"
    if pages:
        page = pages[-1]
        text = page["main_document_text"]
        seen = evaluate_semantic({"kind": "semantic", "history_mode": "current", "instruction": (
            "Match only if this page itself shows that the shop's cart or basket now holds this item, in this variant and "
            f"number: {step['item']}. A button that offers to add it is no proof.")},
            [{"title": page.get("title") or "", "address": page.get("source_url") or "", "text": text[:MAX_PAGE_CHARS]}],
            model_client)
        if seen.status == "matched":
            press = output.get("cart_press")
            pressed = _spaces(press.get("control"))[:80] if isinstance(press, dict) and press.get("used") else ""
            return {"state": "done", "summary": seen.summary, "pressed": pressed, "cart_url": _cart_address(page.get("source_url")), **_open(invocation, step["url"], registry)}
        # A part that was cut off can hold the cart.
        shown = seen.status if len(text) <= MAX_PAGE_CHARS else "unknown"
    press = output.get("cart_press")
    if isinstance(press, dict) and press.get("used"):
        button = f"“{_spaces(press.get('control'))[:80]}”"
        if press.get("reason") == "nothing_sent" and shown == "no_match":
            return {"state": "not_done", "reason": f"I pressed {button} once, but what it wanted to send wasn't clearly just a "
                                                   "change of the cart. So nothing was sent."}
        # What the press did there is known only from the cart, and that did not show the item.
        return {"state": "unclear", "reason": f"I pressed {button} once. What came after it doesn't show the item in a cart. "
                                              "I filled in no personal or payment details."}
    audit = output.get("execution_audit") or {}
    untouched = audit.get("read_only_actions_only") is True or (
        shown == "no_match" and audit.get("page_may_be_submitted") is False and audit.get("sent_in_background") is False)
    state = "not_done" if untouched else "unclear"
    if output.get("press_left_to_person"):
        return {"state": state, "reason": "The way on was a button that may buy or reserve, so I didn't press it."}
    # The page's own words, each checked against the page by the worker.
    blocked = next((_spaces(row.get("value")) for row in output.get("observations") or () if isinstance(row, dict)
                    and row.get("evidence_kind") == "source_blocker" and _spaces(row.get("value"))), "")
    said = f"The website says: “{blocked[:200]}”" if blocked else ""
    return {"state": state, "reason": said}


def _cart_address(url) -> str:
    """Where the cart was seen, unless opening that address could change it again."""
    from nullion.plugins.browser_plugin.press_guard import acting_address

    return "" if not url or acting_address(url, own_page=True) else url


def _open(invocation, url, registry) -> dict:
    """Leave the item's page open for the person. The address of the cart could be one that adds the item again."""
    from nullion.plugins.browser_plugin.press_guard import acting_address

    open_page = getattr(registry.get_resumable_resource("browser_plugin"), "open_for_person", None)
    if not callable(open_page) or acting_address(url):
        return {}
    try:
        answer = open_page(invocation, url)
    except Exception:
        log.warning("Could not open the shop's page", exc_info=True)
        return {}
    return {"opened": answer.status == "completed", "hidden": (answer.output or {}).get("reason") == "no_visible_browser"}
