"""The last page of an order, for the one press that the person says yes to.

First the page is only read, so that a card can show what it says. After the person's yes it is loaded again. Everything
the card showed has to read the same, and then its button gets exactly one click. `press_guard.py` judges the button, and
its rule for a confirmed press decides whether the click goes through. The tab is kept in between, for one try only.
"""
from __future__ import annotations

import asyncio
import json
import logging
import re
import threading
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass
from urllib.parse import urlsplit
from uuid import uuid4

from .browser_policy import BrowserPolicyViolation
from .press_guard import PLACES, acting_address, arm_script, order_page_script, verdict_script

logger = logging.getLogger(__name__)

KEPT_SECONDS = 600
PREPARE_SECONDS, PLACE_SECONDS = 60, 100
AFTER_PRESS_SECONDS = 20

REASONS = {
    "not_allowed": "Only the runtime can do this, for an admin and after the person's yes.",
    "address_refused": "This address is not opened, because opening it could already do something or the browser policy blocks it.",
    "no_shared_browser": "The browser that has the cart cannot be reached.",
    "page_not_read": "The page could not be read.",
    "button_not_clear": "The page does not show exactly one such button.",
    "button_not_an_order": "The button is not one that a yes can cover.",
    "already_used": "This order tab was used already or its time ran out.",
    "another_page": "The page led somewhere else when it was loaded again.",
    "shown_changed": "Something that the card showed reads differently now.",
    "amounts_changed": "The page shows other amounts now.",
    "choice_changed": "Another choice on the page is selected now, such as another address or way of paying.",
    "boxes_changed": "Another box or its text is different now, or another one is required.",
    "box_not_ticked": "The box could not be ticked on its own.",
    "button_covered": "The button cannot be pressed as it is.",
    "stopped": "The request was stopped.",
}


class _NotPressed(Exception):
    def __init__(self, reason, changed=()):
        super().__init__(reason)
        self.reason, self.changed = reason, list(changed)


@dataclass
class _Kept:
    principal: str
    url: str
    page_url: str
    button: dict
    boxes: list
    choices: list
    amounts: list
    target: str
    lease: object
    timer: threading.Timer | None = None


_kept: dict[str, _Kept] = {}
_used: dict[str, _Kept] = {}  # Pressed once. The person may still have to do something there.
_lock = threading.Lock()


class _Try:
    """Says for certain whether the click was sent, also if the wait for it ends too early."""

    def __init__(self):
        self._lock, self._over, self.pressing = threading.Lock(), False, False
        self.sent = False  # The page sent a form by itself, for example when its box was ticked.

    def press_now(self):
        with self._lock:
            if self._over:
                raise _NotPressed("stopped")
            self.pressing = True

    def end(self):
        with self._lock:
            self._over = True
            return self.pressing


@asynccontextmanager
async def _browser(endpoint, principal, seconds):
    """The browser that has the cart. Nothing else interacts with it meanwhile."""
    from playwright.async_api import async_playwright

    from .browser_tab_lease import playwright_worker_context
    from .browser_use_adapter import interaction_lease

    deadline = time.monotonic() + seconds
    async with interaction_lease(endpoint), async_playwright() as playwright, playwright_worker_context(
            playwright, endpoint, principal, deadline=deadline) as (context, _):
        yield context


async def _target_of(context, page):
    session = await context.new_cdp_session(page)
    try:
        return (await session.send("Target.getTargetInfo"))["targetInfo"]["targetId"]
    finally:
        await session.detach()


async def _load(page, url, policy):
    """Open the address, wait until the page settles, and say where it led."""
    from .adaptive_browser import _wait_for_quiet_page
    from .browser_tabs import _guard_request

    await page.route("**/*", lambda route: _guard_request(route, policy))
    await page.goto(url, timeout=20000, wait_until="domcontentloaded")
    await _wait_for_quiet_page(page)
    policy.check_url(page.url)


async def _settled(page, control):
    """What the page shows once two looks in a row are the same. A countdown never is, so the last look counts then."""
    before = now = None
    for _ in range(8):
        now = await page.evaluate(order_page_script(control))
        if now == before:
            break
        before = now
        await asyncio.sleep(0.5)
    return now


async def _payment_field_empty(page):
    """Whether a payment field is empty, in the page or a frame. None if a frame did not answer."""
    script = """() => [...document.querySelectorAll('input,select')].some(el => el.getClientRects().length && !el.value
        && (/(?:^|\\s)cc-/i.test(el.getAttribute('autocomplete') || '')
            || /card-?_?number|cardnumber|cvv|cvc/i.test([el.name, el.id, el.getAttribute('data-testid')].join(' '))))"""

    async def ask(frame):
        async with asyncio.timeout(2):
            return await frame.evaluate(script)

    answers = await asyncio.gather(*map(ask, page.frames), return_exceptions=True)
    if any(answer is True for answer in answers):
        return True
    return None if any(isinstance(answer, BaseException) for answer in answers) else False


async def _prepare(url, control, endpoint, principal, policy):
    from .backends.cdp_backend import TABS_FOR_THE_PERSON
    from .browser_tab_lease import BrowserTabLease

    async with _browser(endpoint, principal, PREPARE_SECONDS) as context:
        page = await context.new_page()
        lease = BrowserTabLease(endpoint)
        try:
            target = await _target_of(context, page)
            lease.record(target)
            TABS_FOR_THE_PERSON.add(target)  # No task may take it while the person decides.
            await _load(page, url, policy)
            if acting_address(page.url, own_page=True):
                raise _NotPressed("address_refused")
            seen = await _settled(page, control)
            if len(seen["buttons"]) != 1:
                raise _NotPressed("button_not_clear")
            button = seen["buttons"][0]
            if button["why"] not in {"says_so", "dialog_says_so"} or not button["control"]:
                raise _NotPressed("button_not_an_order")
            kept = _Kept(principal, url, page.url, button, seen["boxes"], seen["choices"], money_places(seen), target, lease)
            return kept, {"page_url": page.url, "places": seen["places"], "truncated": seen["truncated"], "button": button,
                          "boxes": seen["boxes"], "choices": seen["choices"], "payment_field_empty": await _payment_field_empty(page)}
        except BaseException:
            await lease.cleanup()
            raise


def money_places(seen):
    """Every place of the page that shows an amount, also one without a currency."""
    from nullion.item_values import _amounts, plain

    return [[row["place"], row["text"]] for row in seen["places"]
            if _amounts(plain(row["text"])) or re.search(r"\d[.,]\d\d(?!\d)", plain(row["text"]))]


def _compare(seen, kept, shown, ticked=None, whole=False):
    """Raise unless the page still says what the person saw. `ticked` is the one box that may have changed.

    With `whole`, nobody saw a card, so no amount on the page may be new, gone or different.
    """
    now = {row["place"]: row["text"] for row in seen["places"]}
    changed = [{"place": row["place"], "was": row["text"], "now": now.get(row["place"])}
               for row in shown if now.get(row["place"]) != row["text"]]
    if changed:
        raise _NotPressed("shown_changed", changed)
    if whole and (seen["truncated"] or money_places(seen) != kept.amounts):
        raise _NotPressed("amounts_changed")
    if seen["choices"] != kept.choices:
        raise _NotPressed("choice_changed")
    expected = [{**box, "checked": True} if box["place"] == ticked else box for box in kept.boxes]
    if seen["boxes"] != expected:
        raise _NotPressed("boxes_changed")
    if seen["buttons"] != [kept.button]:
        raise _NotPressed("button_not_clear")


async def _tick(page, place):
    """Tick this box by the keyboard, on the input itself. A click could hit a link in its text."""
    box = (await page.evaluate_handle("place => {" + PLACES + " return elementAt(place); }", place)).as_element()
    if box is None:
        raise _NotPressed("box_not_ticked")
    await box.focus()
    if not await box.evaluate("el => el.getRootNode().activeElement === el && el.matches('input[type=\"checkbox\" i],[role=\"checkbox\"]')"):
        raise _NotPressed("box_not_ticked")
    # The page can move the focus at any moment. So the guard watches this key without any yes.
    armed = await page.evaluate(arm_script())
    if not isinstance(armed, dict) or not armed.get("armed"):
        raise _NotPressed("box_not_ticked")
    await page.keyboard.press("Space")
    seen = await _verdict(page, keep=False)
    if seen is None or seen.get("held") or seen.get("gone"):
        raise _NotPressed("box_not_ticked")


async def _verdict(page, *, keep=True):
    """What the watch saw, or None if the page gave no answer. Only a new document in its place counts as gone."""
    from playwright.async_api import Error as PlaywrightError

    try:
        async with asyncio.timeout(6):
            while True:
                try:
                    return await page.evaluate(verdict_script(keep=keep)) or {}
                except PlaywrightError:
                    if page.is_closed():
                        return None
                    await asyncio.sleep(0.2)  # One document is just being replaced by the next.
    except TimeoutError:
        return None


async def _place(kept, shown, box, endpoint, policy, attempt, whole=False):
    from playwright.async_api import Error as PlaywrightError

    from nullion.tools import tool_execution_cancelled

    control = kept.button["control"]
    async with _browser(endpoint, kept.principal, PLACE_SECONDS) as context:
        page = None
        for tab in context.pages:
            if await _target_of(context, tab) == kept.target:
                page = tab
        if page is None:
            raise _NotPressed("already_used")
        asked = []

        async def answer(dialog):
            if dialog.type == "beforeunload":
                return await dialog.accept()
            asked.append(dialog.message[:500])
            await dialog.dismiss()  # A question of the shop is the person's to answer.

        def note(request):
            if request.is_navigation_request() and request.method not in {"GET", "HEAD"} and request.frame == page.main_frame:
                attempt.sent = True

        page.on("dialog", answer)
        await _load(page, kept.url, policy)
        page.on("request", note)
        if _where(page.url) != _where(kept.page_url):
            raise _NotPressed("another_page")
        _compare(await _settled(page, control), kept, shown, whole=whole)
        if any(row["required"] and not row["checked"] and row["place"] != box for row in kept.boxes):
            raise _NotPressed("boxes_changed")
        if box is not None:
            if not any(row["place"] == box and not row["checked"] for row in kept.boxes):
                raise _NotPressed("box_not_ticked")
            await _tick(page, box)
            _compare(await _settled(page, control), kept, shown, ticked=box, whole=whole)
        if whole:
            shown = [*shown, *({"place": place, "text": text} for place, text in kept.amounts)]  # Compared once more at the click itself.
        button = (await page.evaluate_handle(order_page_script(control, element=True))).as_element()
        if button is None:
            raise _NotPressed("button_not_clear")
        try:
            await button.click(trial=True, timeout=3000)
        except PlaywrightError as failure:
            raise _NotPressed("button_covered") from failure
        opened, before = [], page.url
        asked.clear()
        page.on("popup", lambda tab: opened.append(tab))  # Playwright refuses a built-in method here.
        armed = await page.evaluate(arm_script(allowed=True, single=True, confirmed={
            **kept.button, "url": page.url, "shown": [{"place": row["place"], "text": row["text"]} for row in shown]}))
        if not isinstance(armed, dict) or not armed.get("armed"):
            raise _NotPressed("page_not_read")
        if tool_execution_cancelled():
            raise _NotPressed("stopped")
        attempt.press_now()  # From here on nothing is tried twice, whatever happens.
        lost = False
        try:
            await button.click(timeout=5000)
        except Exception:
            lost = True
            logger.warning("The press of an order button got no receipt")
        seen = await _verdict(page)
        if seen and seen.get("held") and not seen.get("passed") and not seen.get("touched"):
            raise _NotPressed("shown_changed")
        after = await _afterwards(page)
        later = await _verdict(page)
        # The page may have needed a second press of its own, which was held. Then the order may not have been sent.
        certain = bool(not lost and seen and (seen.get("passed") or seen.get("gone")) and later and not later.get("held"))
        return {**_pressed(certain), "page": after, "other_tab": bool(opened), "asked": asked,
                "other_site": urlsplit(page.url).hostname != urlsplit(before).hostname}


def _pressed(certain):
    """`certain` says that the click arrived. Whether the shop took the order, only the shop can say."""
    return {"pressed": True, "certain": certain, "page": None, "other_tab": False, "asked": [], "other_site": False}


async def _afterwards(page):
    """The page that followed. Reading it changes nothing, so a failure here says nothing about the press."""
    from .adaptive_browser import _wait_for_quiet_page

    try:
        async with asyncio.timeout(AFTER_PRESS_SECONDS):
            for _ in range(3):
                await asyncio.sleep(1)
                await _wait_for_quiet_page(page)
            return {"page_url": page.url, "title": await page.title(),
                    "text": (await page.evaluate("() => document.body?.innerText || ''"))[:20000]}
    except Exception:
        return None


def _where(url):
    parts = urlsplit(url)
    return parts.scheme, parts.netloc, parts.path.rstrip("/")


def _reason(error):
    if isinstance(error, _NotPressed):
        return error.reason, error.changed
    if isinstance(error, BrowserPolicyViolation):
        return "address_refused", []
    logger.warning("The page of an order could not be handled: %s", type(error).__name__)
    return "page_not_read", []


def prepare(url, control, endpoint, principal, policy):
    """Read the page and keep its tab. Presses nothing. Returns (what the page shows, None) or (None, reason).

    Without `control`, the page must have exactly one button that says it orders.
    """
    from .browser_tools import _run

    if acting_address(url, own_page=True):
        return None, "address_refused"
    try:
        kept, shown = _run(_prepare(url, control or None, endpoint, principal, policy), timeout_seconds=PREPARE_SECONDS + 10)
    except Exception as error:
        return None, _reason(error)[0]
    tab = "order-" + uuid4().hex
    kept.timer = threading.Timer(KEPT_SECONDS, _expire, args=(tab,))
    kept.timer.daemon = True
    with _lock:
        _kept[tab] = kept
    kept.timer.start()
    return {"order_tab": tab, **shown}, None


def place(tab, shown, box, endpoint, principal, policy, whole=False):
    """One try to press the button. Returns what followed. Without a press, `reason` says why."""
    from .browser_tools import _run

    with _lock:
        kept = _kept.get(tab)
        if kept is None or kept.principal != principal or not shown:
            return {"pressed": False, "reason": "already_used" if shown else "shown_changed", "changed": []}
        _used[tab] = _kept.pop(tab)
    kept.timer.cancel()
    attempt = _Try()
    try:
        return _run(_place(kept, shown, box, endpoint, policy, attempt, whole), timeout_seconds=PLACE_SECONDS + 20)
    except Exception as error:
        if attempt.end() and not isinstance(error, _NotPressed) or attempt.sent:
            logger.warning("The outcome of an order press is not known: %s", type(error).__name__)
            return _pressed(False)
        reason, changed = _reason(error)
        return {"pressed": False, "reason": reason, "changed": changed}


def close(tab):
    """Close the tab, whether it was used or not."""
    with _lock:
        kept = _kept.pop(tab, None) or _used.pop(tab, None)
    if kept is not None:
        _close(kept)


def _close(kept):
    from .backends.cdp_backend import TABS_FOR_THE_PERSON
    from .browser_tools import _run

    if kept.timer:
        kept.timer.cancel()
    try:
        _run(kept.lease.cleanup(), timeout_seconds=15)
    finally:
        TABS_FOR_THE_PERSON.discard(kept.target)


def _expire(tab):
    """Nobody confirmed in time. A tab whose order has begun is no longer among the kept ones, so it stays."""
    with _lock:
        kept = _kept.pop(tab, None)
    if kept is not None:
        try:
            _close(kept)
        except Exception:
            logger.warning("Could not close the tab of an order that nobody confirmed", exc_info=True)
