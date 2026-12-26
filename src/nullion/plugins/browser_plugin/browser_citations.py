"""What a reported fact points to on a captured page, and whether that place shows its value.

A report names a place: page lines, a control, an attribute or a quote. ``cited``
finds it, and ``shows_value`` compares the reported value with the text there.
Neither one changes a value. The caller decides what happens to a fact that fails.
"""
from __future__ import annotations

from dataclasses import dataclass
import json
import re
from typing import Any

MAX_CITED_TEXT = 2000


@dataclass(frozen=True)
class Citation:
    page: dict[str, Any]
    quote: str
    shown: str
    """The text that has to show the value. For a control this is one of its properties."""
    location: tuple | None = None
    kind: str | None = None
    setting: bool = False
    spans: tuple[tuple[int, int], ...] = ()
    """Offsets in the page text, one for each time the cited words appear."""
    control_place: tuple[int, int] | None = None
    """For a control, the place of its own words, or of the nearest element with words."""
    restored: bool = False
    """The report left out the value or the quote, and one place on the page supplied both."""


def _cased(letter):
    return letter.lower() != letter.upper()


def _occurrences(text, words):
    """Places where ``text`` shows ``words``. Only spaces and line breaks may differ.

    Two numbers or two words never become one: "1 2" does not show "12".
    """
    pattern, previous, gap = [], "", False
    for letter in words.strip():
        if letter.isspace():
            gap = True
            continue
        if previous:
            joined = (previous.isdigit() and letter.isdigit()) or (_cased(previous) and _cased(letter))
            pattern.append((r"\s+" if gap else "") if joined else r"\s*")
        pattern.append(re.escape(letter))
        previous, gap = letter, False
    return re.finditer("".join(pattern), text) if pattern else iter(())


def shows_value(text, value):
    """Whether ``text`` shows the whole value. "19:30" does not show "9:30", and "Unavailable" does not show "available"."""
    for found in _occurrences(text, value):
        before, after = text[max(0, found.start() - 2):found.start()], text[found.end():found.end() + 4]
        first, last = found[0][0], found[0][-1]
        if first.isdigit() and re.search(r"\d[.,:]?\Z", before):
            continue
        # "$73" is the same price as "$73.00".
        if last.isdigit() and re.match(r"\d|[.,:]\d", after) and not re.match(r"[.,]0{1,2}(?!\d)", after):
            continue
        if before and _cased(first) and _cased(before[-1]) and not (before[-1].islower() and first.isupper()):
            continue
        return True
    return False


def places_of(text, words):
    """Every place where the text shows the words."""
    return tuple(found.span() for found in _occurrences(text, words))


def value_span(text, value):
    """Where the value stands in the text, when it stands there once."""
    found = places_of(text, value)
    return found[0] if len(found) == 1 else None


def selected_value_is_enabled(control, value):
    return (control.get("disabled") is False and control.get("value") == value
            and any(option.get("value") == value and option.get("selected") is True
                    and option.get("disabled") is False for option in control.get("options") or ()))


def _usable(control, blocked):
    """A hidden or disabled control offers nothing. A disabled one can still show why a task is blocked."""
    return control.get("visible") is not False and (control.get("disabled") is not True or blocked)


def _control(observation, page, blocked):
    index, name = observation.control_index, observation.control_property
    controls = page.get("controls") or []
    if index is None or index >= len(controls):
        return "control_property_not_captured" if name else "quote_not_captured"
    control = controls[index]
    places = page.get("control_places") or ()
    place = (places[index],) if index < len(places) and places[index] else ()
    around = page.get("control_around") or ()
    nearest = place[0] if place else around[index] if index < len(around) else None
    hidden_select = control.get("tag") == "SELECT" and control.get("visible") is False
    if name is None and hidden_select and observation.value == observation.quote and selected_value_is_enabled(
            control, observation.value):
        name = "value"
    if name is None:
        words = observation.quote or observation.value or ""
        for field in ("text", "label", "value") if words and _usable(control, blocked) else ():
            shown = str(control.get(field) or "")
            if found := next(_occurrences(shown, words), None):
                return Citation(page, found[0], shown, (field, index, *found.span()), spans=place, control_place=nearest)
        return "quote_not_captured"
    captured, display = control.get(name), name in {"label", "text"}
    if display and not str(captured or "").strip():
        # A button shows one of the two. The other can be empty.
        captured = control.get("text" if name == "label" else "label")
    if (captured is None
            or display and (control.get("visible") is not True or control.get("disabled") is not False
                            or not isinstance(captured, str) or not captured.strip())
            or hidden_select and name == "value" and not selected_value_is_enabled(control, captured)):
        return "control_property_not_captured"
    shown = captured if isinstance(captured, str) and captured else json.dumps(captured, ensure_ascii=False)
    if len(shown) > MAX_CITED_TEXT:
        return "control_property_size"
    quote = shown if display else f"{control.get('label') or control.get('text') or ''}\n{name}: {shown}".strip()
    return Citation(page, quote, shown, ("captured_control_property", None, index, name),
                    kind="captured_control_property", setting=hidden_select, spans=place, control_place=nearest)


def _lines(selection, page):
    lines = page["text_lines"]
    if not 0 <= selection.start_line <= selection.end_line < len(lines):
        return "invalid_text_selection"
    shown = "\n".join(lines[selection.start_line:selection.end_line + 1])
    if not shown.strip() or len(shown) > MAX_CITED_TEXT:
        return "text_selection_size"
    spans = ()
    if whole := (page.get("visible_text") or "").splitlines(keepends=True):
        start = sum(map(len, whole[:selection.start_line]))
        text = "".join(whole[selection.start_line:selection.end_line + 1])
        # Empty lines around a row do not move it into the next one.
        spans = ((start + len(text) - len(text.lstrip()), start + len(text.rstrip())),)
    return Citation(page, shown, shown, ("lines", selection.start_line, selection.end_line), spans=spans)


def _only_place(page, words, *, whole_line):
    """The one place on the page with these words, unless a hidden or disabled control has them too."""
    words = " ".join(words.split())
    for control in page["controls"]:
        if not _usable(control, False) and any(
                words in {" ".join(text.split()) for text in (field, *field.splitlines())}
                for field in (str(control.get(key) or "") for key in ("text", "label", "value"))):
            return None
    text, places, offset = page["visible_text"], [], 0
    if whole_line:
        for line in text.splitlines(keepends=True):
            if " ".join(line.split()) == words:
                places.append((offset, offset + len(line.rstrip("\r\n"))))
            offset += len(line)
    elif shows_value(text, words):
        places = places_of(text, words)
    if len(places) != 1:
        return None
    (start, end), = places
    return Citation(page, text[start:end], text[start:end], ("visible_text", None, start, end),
                    spans=((start, end),), restored=True)


def cited(observation, pages, *, blocked=False):
    """The place a fact points to, or the reason why there is no such place."""
    selection = observation.text_selection
    source = selection.source_id if selection else observation.source_id
    candidates = pages[source:source + 1] if source is not None else (
        pages[-1:] if observation.source_url is None else list(reversed(pages)))
    if observation.source_url is not None:
        candidates = [page for page in candidates if page["url"] == observation.source_url]
    if not candidates:
        return "source_not_captured"
    if selection:
        if observation.value is None and (observation.control_index, observation.attribute_index) != (None, None):
            # Two places and no value: nothing says which one the fact means.
            return "conflicting_evidence_references"
        return _lines(selection, candidates[0])
    if (index := observation.attribute_index) is not None:
        attributes = candidates[0].get("attributes", ()) if source is not None else ()
        if index >= len(attributes):
            return "attribute_not_captured"
        value = attributes[index]["value"]
        return Citation(candidates[0], value, value, ("captured_dom_attribute", index, None, None),
                        kind="captured_dom_attribute")
    if observation.control_index is not None or observation.control_property is not None:
        places = [_control(observation, page, blocked) for page in candidates]
        return next((place for place in places if isinstance(place, Citation)), places[0])
    quote, value = observation.quote, observation.value
    if observation.semantic_role in {None, "context"} and value is not None and quote in {None, value}:
        if page := next((page for page in candidates if page["url"] == value), None):
            return Citation(page, value, value, ("captured_source_url", None, None, None), kind="captured_source_url")
    if quote is None or value is None:
        # One of them is enough when it names one place. A value alone could be part of any result, so it needs a whole line.
        words = quote if value is None else value if source is not None else None
        return (words and len(candidates) == 1 and _only_place(
            candidates[0], words, whole_line=value is not None)) or "missing_value_or_quote"
    for page in candidates:
        for field in ("visible_text", "text"):
            if spans := places_of(page.get(field) or "", quote):
                return Citation(page, quote, quote, (field, None, *spans[0]) if len(spans) == 1 else None,
                                spans=spans if field == "visible_text" else ())
    return "quote_not_captured"
