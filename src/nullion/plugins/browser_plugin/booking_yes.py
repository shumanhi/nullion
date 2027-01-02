"""One yes for a whole booking or purchase: what the card showed, and whether the page still says the same.

press_guard.py judges every press and order_page_script() reads the page. This file only decides what one yes covers.
The model points at the terms. Their words come from the page, and every check here is made without the model.
"""
from __future__ import annotations

import re
import time
from calendar import month_name
from dataclasses import dataclass, field
from datetime import date
from urllib.parse import urlsplit

from nullion.plugins.browser_plugin.order_page import money_places
from nullion.plugins.browser_plugin.press_card import on_card

# The buttons that may be pressed before the last one, such as "Continue as guest".
MOST_BETWEEN = 4
# How long a yes counts once the person gave it.
YES_SECONDS = 300
TERMS = {"place": "Where", "person": "For", "time": "When", "total": "Total", "cancellation": "Cancellation", "other": "Also"}
_ORDERS = {"says_so", "dialog_says_so"}
_CLOCK = re.compile(r"\d{1,2}:\d{2}(?::\d{2})?")
_LINE = 160  # Letters in a line that holds several short texts.
_MOST_LINES = 40
_MOST_LETTERS = 3000  # A longer message can be split, and the button would stand below a part without the total.

REASONS = {
    "time_over": "The confirmation is too old.",
    "too_many_presses": "Too many buttons were pressed since the confirmation.",
    "page_not_read": "The page can't be read completely.",
    "pressed_later": "The page itself tried another press after the last one.",
    "not_watched": "The page was replaced after the last press.",
    "another_site": "The page is on another site now.",
    "amounts_changed": "An amount on the page is new, gone or different.",
    "shown_changed": "Something that the card showed reads differently now.",
    "choice_changed": "A choice on the page is different now.",
    "boxes_changed": "A box on the page is new or was changed.",
    "new_details": "The page asks for details that were not there before.",
    "new_text": "There is new text beside the last button.",
    "button_changed": "The last button is gone, moved or reads differently.",
}


@dataclass
class Agreed:
    session: str  # The tab. In any other tab this yes does not count.
    press: dict  # The last button as the guard judged it, with its site and its place on the page.
    shown: list  # Every place that has to read the same, as {"place", "text"}. With "clocks", these clocks in it may go on.
    amounts: list
    choices: list
    boxes: list
    fields: set
    beside: set
    lines: list = field(default_factory=list)
    address_days: list = field(default_factory=list)  # Days that only the page's address names. It has to go on naming them.
    until: float | None = None
    between: int = 0
    watched: bool = False  # A press was made, so the watch of its page has to be there still.


def _still(text, clocks):
    """The text without the value of these clocks, counted from the front."""
    at = iter(range(len(text)))
    return _CLOCK.sub(lambda match: "0:00" if next(at) in clocks else match.group(), text)


def has_clock(page):
    return any(_CLOCK.search(row["text"]) for row in page["places"])


def ticking(before, page):
    """{place: its clocks that went on between two reads}, such as how long a time is held. Nothing else changed there."""
    was, found = {row["place"]: row["text"] for row in before["places"]}, {}
    for row in page["places"]:
        old, new = _CLOCK.findall(was.get(row["place"], "")), _CLOCK.findall(row["text"])
        moved = [at for at, (one, two) in enumerate(zip(old, new)) if one != two]
        if moved and len(old) == len(new) and _still(was[row["place"]], moved) == _still(row["text"], moved):
            found[row["place"]] = moved
    return found


def _site(url):
    parts = urlsplit(str(url or ""))
    return parts.scheme, parts.netloc


def _beside(page, place):
    return {inside for row in page["last"] if row["place"] == place for inside in row["places"]}


def _last_button(page, held):
    """The held button, or the only one on the page that says it orders. None if that is not clear."""
    wanted = [row for row in page["last"] if row["why"] in _ORDERS and row["control"]]
    if (held or {}).get("why") in _ORDERS:
        wanted = [row for row in wanted if (row["place"], row["control"]) == (held.get("place"), held.get("control"))]
    return wanted[0] if len(wanted) == 1 else None


def _names_day(text, day):
    """Whether a text of the page names this day. In digits only with a year, and not if 3/9/2027 can also mean the other day."""
    from nullion.page_answer import _shown_days
    from nullion.research_page_dates import _calendar_words

    months, _ = _calendar_words()
    # A short name such as "Mar" is a weekday in some languages. Here the month is known.
    text = re.sub(r"[^\W\d_]{3,}", lambda word: month_name[day.month] if day.month - 1 in months.get(word[0].casefold(), ()) else word[0], text)

    def found(years, **how):
        return {(month, number) for year, month, number, weekdays in _shown_days(text, **how)
                if year in years and (not weekdays or day.weekday() in weekdays)}

    mine = (day.month, day.day)
    return mine in found((None, day.year), numbers=False) or {mine, mine[::-1]} & found((day.year,)) == {mine}


def _in_address(url):
    return sorted(set(re.findall(r"(?<!\d)\d{4}-\d\d-\d\d(?!\d)", url)))


def _about_days(days, shown, url):
    """(what the card says about the days that the page does not show, those of them that its address names).

    `days` comes from the model as YYYY-MM-DD. An order without a date gets the line as well, because a model can forget one.
    """
    if not days:
        return ["No date was named here. Check the page."], []
    asked = []
    for text in days:
        try:
            asked.append(date.fromisoformat(text))
        except (TypeError, ValueError):
            return ["I couldn't check the date on the page. Make sure that it is right."], []
    open_days = [day for day in dict.fromkeys(asked) if not any(_names_day(text, day) for text in shown)]
    addressed = [day.isoformat() for day in open_days if day.isoformat() in _in_address(url)]
    return [f"I couldn't check {day:%a, %b} {day.day}, {day.year} on the page. "
            + ("Only the page's address names it. " if day.isoformat() in addressed else "") + "Make sure that it is right."
            for day in open_days], addressed


def agree(session, page, url, held, terms, clocks=None, days=None):
    """(what the yes will cover, the terms that the page does not show). The first is None if one yes covers one press only.

    `clocks` are the places where a clock runs. They show no term of the card. `days` are the days the order is for.
    """
    from nullion.item_values import plain

    clocks = clocks or {}
    button = _last_button(page, held)
    if button is None or page["truncated"] or any(box.get("cut") for box in page["boxes"]):
        return None, []
    rows, cited, missing = page["places"], [], []
    amounts = money_places(page)
    priced = {place for place, _ in amounts}
    for term in terms:
        words = plain(term["text"])
        found = [row for row in rows if row["place"] not in clocks and len(words) > 1 and words in plain(row["text"])
                 and row.get("chosen") is not False and not row.get("struck") and (term["kind"] != "total" or row["place"] in priced)]
        if not found:
            missing.append(term["text"])
            continue
        cited.append((term["kind"], min(found, key=lambda row: len(row["text"]))))
    if missing:
        return None, missing
    details = [row for row in rows if "label" in row]
    beside = _beside(page, button["place"])
    places = {row["place"]: row["text"] for row in [*(row for _, row in cited), *details]} | dict(amounts) | {
        row["place"]: row["text"] for row in rows if row["place"] in beside}
    # A day that is offered but not chosen is not the day of this order.
    offered = tuple(row["place"] + "/" for row in page["choices"] if not row["selected"])
    on_page = [*(row["text"] for row in page["choices"] if row["selected"]), *(
        row["text"] for row in rows if row["place"] in places and row.get("chosen") is not False and not row.get("struck")
        and not f"{row['place']}/".startswith(offered))]
    # Only if the guard and the model both see no order, one line stands for the day, the total and the cancellation rule.
    only_sends = bool((held or {}).get("only_sends")) and not days and not priced and not names_order_terms(kind for kind, _ in cited)
    about_days, address_days = ([], []) if only_sends else _about_days(days, on_page, str(url or ""))
    lines = [*about_days, *_lines(page, cited, details, priced, beside, clocks, button["control"], only_sends=only_sends)]
    if len(lines) > _MOST_LINES or sum(map(len, lines)) > _MOST_LETTERS:
        return None, []  # Nobody reads that on a card.
    return Agreed(
        session=session, press={**{key: button[key] for key in ("why", "control", "amounts", "place")}, "url": url},
        shown=[{"place": place, **({"text": _still(text, clocks[place]), "clocks": clocks[place]} if place in clocks else {"text": text})}
               for place, text in places.items()],
        amounts=[[place, _still(text, clocks.get(place, ()))] for place, text in amounts], choices=page["choices"], boxes=page["boxes"],
        beside=beside, fields={row["place"] for row in details} | {row["place"] for row in page["empty"]}, lines=lines,
        address_days=address_days), []


def _joined(name, texts):
    """Short texts of the page side by side in as few lines as possible, each text whole."""
    lines = []
    for text in dict.fromkeys(texts):
        if lines and len(lines[-1]) + len(text) + 3 <= _LINE:
            lines[-1] += f" · {text}"
        else:
            lines.append(f"{name}: {text}")
    return lines


def names_order_terms(kinds):
    """Whether the model named something that only an order has. A place is none: every page has a heading to name."""
    return any(kind not in {"other", "place"} for kind in kinds)


def _lines(page, cited, details, priced, beside, clocks, control, *, only_sends=False):
    """What the card shows, in the words of the page and without any formatting."""
    filled = [row for row in details if row["text"] != row["label"]]

    named, kinds = {row["place"] for _, row in cited}, {kind for kind, _ in cited}
    chosen = {row["place"] for row in page["choices"]}
    lines = list(dict.fromkeys(f"{TERMS.get(kind, 'Also')}: {on_card(row['text'])}" for kind, row in cited if row["text"] != control))
    lines += [f"Filled in: {on_card(row['label']) or 'a field'}: {on_card(row['text'])}" for row in filled if row["place"] not in chosen | named]
    for box in page["boxes"]:
        if box["checked"]:
            lines.append(f"Ticked: {on_card(box['text']) or 'a box without a text'}")
    for row in page["choices"]:
        if row["selected"] is not False:
            what = ": ".join(part for part in (on_card(row["group"]), on_card(row["text"])) if part) or "a choice without a text"
            lines.append(("Chosen: " if row["selected"] else "I can't tell whether this is chosen: ") + what + ("" if row["seen"] else " (not visible on the page)"))
    # Each place with all its words, also if a part of it stands on a line of its own. Cutting parts out could change an amount.
    names = {row["label"] for row in [*details, *page["empty"]]}
    near, other = [], []
    for row in page["places"]:
        if row["place"] in named | chosen or "label" in row or row["place"] not in beside | priced or row["text"] == control:
            continue
        if row["text"] in names and row["place"] not in priced:
            continue
        if row["place"] in priced or row["place"] not in clocks and re.search(r"\w", row["text"]):  # An arrow says nothing.
            (near if row["place"] in beside else other).append(on_card(row["text"]))
    lines = list(dict.fromkeys([*lines, *_joined("Beside the button", near), *_joined("Other amounts on the page", other)]))
    for kind, name in (("total", "total"), ("cancellation", "cancellation rule")):
        if kind not in kinds and not only_sends:
            lines.append(f"No {name} was named here. Check the page.")
    if only_sends:
        lines.append("No date was named, and I found no price or cancellation rule here. Check the page.")
    lines.append(f"Your yes counts up to “{on_card(control)}”. I ask again if something changes.")
    return lines


def changed(agreed, page, url, watch=None, *, last):
    """Why the yes no longer counts, as a key of REASONS, or None. `last` is the press that orders.

    `watch` is what the watch of the press before says now: whether it is `live`, and whether it `held` another press.
    """
    if agreed.until is None or time.monotonic() > agreed.until:
        return "time_over"
    if not last and agreed.between >= MOST_BETWEEN:
        return "too_many_presses"
    if _site(url) != _site(agreed.press["url"]):
        return "another_site"
    if not isinstance(page, dict) or page["truncated"]:
        return "page_not_read"
    if agreed.watched and not (watch or {}).get("live"):
        return "not_watched"
    if agreed.watched and watch.get("held"):
        return "pressed_later"
    clocks = {row["place"]: row["clocks"] for row in agreed.shown if row.get("clocks")}
    now = {row["place"]: _still(row["text"], clocks.get(row["place"], ())) for row in page["places"]}
    if [[place, now[place]] for place, _ in money_places(page)] != agreed.amounts:
        return "amounts_changed"
    if any(now.get(row["place"]) != row["text"] for row in agreed.shown):
        return "shown_changed"
    if set(agreed.address_days) - set(_in_address(str(url))):
        return "shown_changed"
    # A window in between can bring choices and boxes of its own. They may not be set already.
    if any(row not in page["choices"] for row in agreed.choices) or any(
            row["selected"] is not False for row in page["choices"] if row not in agreed.choices):
        return "choice_changed"
    known = {row["place"] for row in agreed.boxes}
    if any(row not in page["boxes"] for row in agreed.boxes) or any(
            row["checked"] for row in page["boxes"] if row["place"] not in known):
        return "boxes_changed"
    filled = {row["place"] for row in page["places"] if "label" in row}
    if filled - agreed.fields:
        return "new_details"
    if not last:
        return None
    if {row["place"] for row in page["empty"]} - agreed.fields or any(row["required"] for row in page["boxes"] if row["place"] not in known):
        return "new_details"
    if not any(all(row[key] == agreed.press[key] for key in ("place", "control", "why")) for row in page["last"]):
        return "button_changed"
    return "new_text" if _beside(page, agreed.press["place"]) - agreed.beside else None
