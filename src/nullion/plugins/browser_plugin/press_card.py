"""The words of a card for one held press, from what press_guard.py saw. No model writes them."""
from __future__ import annotations

import re
from urllib.parse import urlsplit

_LONGEST = 300
# A page can hold characters that a chat reads as formatting, such as a link with a false name or struck words.
_PLAIN = str.maketrans({"*": "∗", "~": "∼", "`": "ʼ", "[": "［", "]": "］", "<": "‹", ">": "›", "|": "¦", "\\": "＼"})
_EMPHASIS = re.compile(r"(?<!\w)_|_(?!\w)")


def _short(text):
    """The start of a long text, and the words around every number after it. So no fee and no deadline is left out."""
    text = " ".join(text.split())
    if len(text) <= _LONGEST:
        return text
    parts, end = [text[:_LONGEST]], _LONGEST
    for match in re.finditer(r"\d+", text):
        if match.end() > end:
            start = max(match.start() - 60, end)
            stop = match.end() + 60
            parts.append(("" if start == end else "… ") + text[start:stop])
            end = stop
    return "".join(parts) + ("…" if end < len(text) else "")


def on_card(text):
    """Words of a page for a card, without anything that a chat reads as formatting."""
    from nullion.artifacts import literal_attachment_text

    return literal_attachment_text(_EMPHASIS.sub("＿", _short(str(text or ""))).translate(_PLAIN).replace("://", ": //"))


def one_press(held, *, one_reader):
    """(question, button, lines) of a card for this held press alone, from what code knows about it. None without its words."""
    control, site = on_card(held.get("control")), on_card(urlsplit(str(held.get("page_url") or "")).hostname)
    if not control or not site:
        return None
    lines = [held["confirmation_ended"]] if held.get("confirmation_ended") else []
    # Others would read what stands around a price.
    lines += [f"At this button: {on_card(text)}" for text in held.get("amounts") or ()] if one_reader else []
    if fields := ", ".join(filter(None, map(on_card, held.get("filled_fields") or ()))):
        lines.append(f"Filled in on the page: {fields}")
    lines.append("Your yes counts for this one press." + (" I found no price or cancellation rule on the page. Check it first." if held.get("only_sends") else " Check the total and the cancellation rule on the page first."))
    return (f"The button “{control}” on {site} can buy, book, pay, cancel or send something. Shall I press it?",
            f"Press “{control}”", tuple(dict.fromkeys(lines)))


def pressed_already(held, *, one_reader):
    """What to say instead of a card once a press went out under a yes, or may have. Another yes could order twice."""
    from nullion.chat_text import _report_source_url

    control = on_card(held["already_pressed"])
    url = _report_source_url(held.get("page_url")) if one_reader else None
    return " ".join(filter(None, (
        f"I already pressed “{control}” once after your yes." if control else "I already pressed a button once after your yes.",
        "Check whether it went through before you try again.", url and f"[Open the page]({url})")))
