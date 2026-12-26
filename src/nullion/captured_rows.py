"""Decide whether a place on a captured page belongs to an item on that page.

This is the only owner of that decision. It uses only what the live page marks:
its table rows, list rows, cards, columns and its one main heading. The text
alone never answers, because in a plain list the next item's price looks the
same as this one's. The answers are:

- ``THIS``: a marked row or card holds both the item and the field.
- ``ANOTHER``: the field is in a row of the item's own list that names another reported item.
- ``UNCLEAR``: marks separate the two, or several items share one, without saying whose the field is.
- ``None``: no mark sets the field apart from the item, such as a date above the whole list.

Only ``THIS`` proves that a value is the item's own.
"""
from __future__ import annotations

from functools import lru_cache

THIS, ANOTHER, UNCLEAR = "this", "another", "unclear"
# What a mark is, as the page capture numbers them.
# Cards are made of the same parts. A block only has the same class as a neighbour, and a part only some of it.
PART, CARD, LIST_ROW, TABLE_ROW, BLOCK = 0, 1, 2, 3, 4


@lru_cache(maxsize=4)
def _browser_offsets(text):
    return [place for place, letter in enumerate(text) for _ in range(1 + (ord(letter) > 0xFFFF))] + [len(text)]


def text_spans(text, spans):
    """Offsets from a browser as offsets into ``text``. A browser counts an emoji as two letters."""
    if any(ord(letter) > 0xFFFF for letter in text):
        places = _browser_offsets(text)
        return [span and span[1] < len(places) and (places[span[0]], places[span[1]]) or None for span in spans]
    return [span and tuple(span) for span in spans]


def page_marks(text, captured):
    """The marks from the page capture, with offsets into ``text``."""
    def spans(rows):
        return text_spans(text, rows)

    marks = captured.get("marks") or ()
    subject, words = captured.get("subject"), captured.get("words") or ()
    return {
        "marks": [(*span, *mark[2:]) for mark, span in zip(marks, spans([mark[:2] for mark in marks])) if span],
        "columns": [(head, [cell for cell in spans(cells) if cell]) for head, cells in (
            (spans([head])[0], cells) for head, cells in captured.get("columns") or ()) if head],
        "broken": [span for span in spans(captured.get("broken") or ()) if span],
        # Each element with words of its own, and which ones look alike: the same tag, role and classes.
        "words": [(*span, word[2]) for word, span in zip(words, spans([word[:2] for word in words])) if span],
        "subject": tuple(spans([subject[:2], subject[2:]])) if subject else None,
    }


def _holds(outer, inner):
    return outer[0] <= inner[0] and inner[1] <= outer[1]


def _around(marks, span):
    """The marks that hold the span, from the smallest one. The page lists an outer mark first."""
    held = [(mark[1] - mark[0], -order, mark) for order, mark in enumerate(marks) if _holds(mark, span)]
    return [mark for *_, mark in sorted(held)]


def _alike(page, item):
    """The other texts that look like the item's name. Each can name another item."""
    looks = {look for start, end, look in page["words"] if start < item[1] and item[0] < end}
    return [(start, end) for start, end, look in page["words"] if look in looks and (end <= item[0] or item[1] <= start)]


def _beside_its_like(page, item, block):
    """Whether a neighbour of this block has a text that looks like the item's name. Then both can be items."""
    beside = [mark for mark in page["marks"] if mark[2] == block[2] and mark != block]
    return not page["words"] or any(_holds(mark, name) for name in _alike(page, item) for mark in beside)


def _record(page, item, field=None):
    """The first mark around the item that is more than its name, and whether smaller ones just hold the name.

    An item can also be cited with its whole row. That row counts when it holds the field.
    """
    inside, around = False, _around(page["marks"], item)
    # The parts of one item, such as its times and its prices, are not items. A row or card around them says so.
    # Blocks of one class can be items, so only a row that the page itself marks outranks them.
    outer = {mark[3] for mark in around if mark[:2] != item}
    inner = {PART, BLOCK} if outer & {LIST_ROW, TABLE_ROW} else {PART} if CARD in outer else set()
    around = [mark for mark in around if mark[3] not in inner or _beside_its_like(page, item, mark)]
    for mark in around:
        if mark[:2] != item or field is not None and _holds(mark, field):
            return mark, inside
        inside = True
    return None, inside


def _one_place(page, item, field, whole, others):
    """The answer for one place of the item and one place of the field. ``whole`` is all the text cited for the field."""
    marks = page["marks"]
    under = [head for head, cells in page["columns"] if any(_holds(cell, field) for cell in cells)]
    if item in under:
        return THIS
    if under and any(head == item for head, _ in page["columns"]):
        return UNCLEAR
    record, inside = _record(page, item, field)
    if record is not None:
        if _holds(record, field):
            # A name with equal elements beside it can be one of several items here. Only a table row has equal cells.
            clear = (not inside or record[3] == TABLE_ROW) and not any(_holds(record, other) for other in others)
            clear = clear and (record[3] == TABLE_ROW or not any(_holds(record, name) for name in _alike(page, item)))
            # Lines that only a line break separates are plain text. They can be several items with their prices.
            broken = [lines for lines in page["broken"] if _holds(record, lines)]
            clear = clear and not all(any(_holds(lines, place) for lines in broken) for place in (item, field))
            return THIS if clear else UNCLEAR
        # One item can take several rows, so another row counts against it only when it names another item.
        if record[3] in (LIST_ROW, TABLE_ROW) and any(mark[2] == record[2] and _holds(mark, field) and any(_holds(mark, other) for other in others)
                                     for mark in marks):
            return ANOTHER
        # Only rows beside the item's own one count. A wrapper around the whole list has a date or a filter beside it.
        if any(mark[2] == record[2] and _holds(mark, field) for mark in marks):
            return UNCLEAR
    if page["subject"]:
        # The text under the page's one main heading, up to the next heading, and outside any list there.
        head, rest = page["subject"]
        if head[0] == item[0] and head[1] <= item[1] <= rest[1] and _holds((head[0], rest[1]), field) \
                and all(_holds(whole, mark) for mark in _around(marks, field)):
            return THIS
    return None


def owner(page, items, fields, others=()):
    """Whether one of the ``fields`` places belongs to the item cited at ``items``. See the answers above.

    ``page`` comes from ``page_marks``. Each field place is ``(span, whole citation)``.
    ``others`` are the places of the other reported items.
    """
    records = {record for item in items if (record := _record(page, item)[0])}
    answers = [_one_place(page, item, field, whole, [other for other in others if other[1] <= item[0] or item[1] <= other[0]])
               for item in items for field, whole in fields]
    if len(records) > 1:  # Several rows show this name.
        return UNCLEAR if any(_holds(record, field) for record in records for field, _ in fields) or None not in answers else None
    if THIS in answers:
        return THIS
    if not answers or None in answers:
        return None
    return ANOTHER if all(answer == ANOTHER for answer in answers) else UNCLEAR


def names_another(page, place, spots):
    """Whether this place also holds a text that looks like the item's name and says something else.

    ``spots`` are the places of the name. The same name again, such as a title above and below a picture, is no other item.
    """
    named = {(start, end) for start, end, _ in page["words"] if any(start < spot[1] and spot[0] < end for spot in spots)}
    return any(other not in named and _holds(place, other) for spot in spots for other in _alike(page, spot))


def in_list(page, items):
    """Whether the page marks one of these places as part of a row or card."""
    return any(_record(page, item)[0] for item in items)


def same_item(page, first, second):
    """Whether two citations name one item: they start together, or one marked row holds both."""
    for one in first:
        for two in second:
            row = _record(page, one, two)[0]
            if one[0] == two[0] or row and _holds(row, two) and row == _record(page, two, one)[0]:
                return True
    return False


def row_of(page, item, other=None):
    """The place of the marked row around this item, or None."""
    row = _record(page, item, other)[0]
    return row and row[:2]


def list_start(page, item):
    """Where the first row beside this item's own row starts, or None. The text above it is about the whole list."""
    row = _record(page, item, item)[0]
    return min((mark[0] for mark in page["marks"] if row and mark[2] == row[2]), default=None)


def next_row(page, item):
    """The place of the row after the one that holds this item, or None at the end of its list."""
    row = _record(page, item, item)[0]
    return min((mark[:2] for mark in page["marks"] if row and mark[2] == row[2] and mark[0] >= row[1]), default=None)


def same_row(page, first, second):
    """Whether two citations name one item by its row. One can be the whole row and the other the name in it.

    A text in the row that looks like the name can be another item, such as one of several times.
    """
    if first == second:
        return True
    short, long = sorted((first, second), key=lambda place: place[1] - place[0])
    row = _record(page, first, second)[0]
    return bool(row and page["words"]) and _holds(long, short) and _holds(row, long) and row == _record(page, second, first)[0] \
        and not any(_holds(row, name) for name in _alike(page, short))
