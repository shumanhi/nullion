"""One yes for the same "Submit" button until a request is done, such as the answers of a quiz.

press_guard.py judges every press and says which buttons may be offered this (`repeats`). This file only decides what
the yes covers. It is an offer on the card beside the yes for one press, never in a saved job.
"""
from __future__ import annotations

import time
from dataclasses import dataclass
from urllib.parse import urlsplit

from nullion.plugins.browser_plugin.booking_yes import names_order_terms
from nullion.plugins.browser_plugin.press_card import on_card

MOST_PRESSES = 30
# Without a press for this long, the yes is over.
IDLE_SECONDS = 300


def _site(url):
    parts = urlsplit(str(url or ""))
    return f"{parts.scheme}://{parts.netloc}"


def offer(held, choice):
    """What the card can offer for this held press, or None: the button, its site, and the words of the choice and its line.

    `choice` is what the model asks the person. A day or a term of an order in it speaks against the offer.
    """
    if (not held.get("repeats") or not held.get("control") or held.get("amounts") or held.get("filled_fields") or "already_pressed" in held
            or choice.get("days") or names_order_terms(row.get("kind") for row in choice.get("terms") or () if isinstance(row, dict))):
        return None
    site = on_card(urlsplit(str(held.get("page_url") or "")).hostname)
    if not site:
        return None
    return {"control": held["control"], "site": _site(held["page_url"])}, (
        f"Press “{on_card(held['control'])}” on {site} whenever it is needed, until this is done"), (
        f"With 2, I can also send other answers that I fill in there, up to {MOST_PRESSES} times. I ask again if the page asks for anything else.")


@dataclass
class RepeatYes:
    session: str  # The tab. In any other tab this yes does not count.
    control: str
    site: str
    until: float
    left: int = MOST_PRESSES

    def covers(self, session, held):
        """Whether this press, as the guard just held it, is the same harmless button once more."""
        return (self.left > 0 and time.monotonic() < self.until and session == self.session and bool(held.get("repeats"))
                and held.get("why") == "says_so" and held.get("control") == self.control and _site(held.get("url")) == self.site
                and not held.get("amounts") and not held.get("href"))

    def used(self):
        self.left, self.until = self.left - 1, time.monotonic() + IDLE_SECONDS
