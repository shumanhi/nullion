"""Decide whether a place on a captured page belongs to an item on that page.

This is the only owner of that decision. It uses only what the live page marks:
its table rows, list rows, cards, columns, links and its one main heading. The text
alone never answers, because in a plain list the next item's price looks the
same as this one's. The answers are:

- ``THIS``: a marked row or card holds both the item and the field, or the page is about this one item.
- ``ANOTHER``: the field is in a row of the item's own list that names another reported item.
- ``UNCLEAR``: marks separate the two, or several items share one, without saying whose the field is.
- ``None``: no mark sets the field apart from the item, such as a date above the whole list.

Only ``THIS`` proves that a value is the item's own.
"""
from __future__ import annotations

from functools import lru_cache
from urllib.parse import urlsplit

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
    subject, words, links = captured.get("subject"), captured.get("words") or (), captured.get("links") or ()
    places = captured.get("addresses") or ()
    subject = tuple(spans([subject[:2], subject[2:]])) if subject else None
    named = subject and subject[0] and text[slice(*subject[0])].split()
    page = {
        "marks": [(*span, *mark[2:]) for mark, span in zip(marks, spans([mark[:2] for mark in marks])) if span],
        "columns": [(head, [cell for cell in spans(cells) if cell]) for head, cells in (
            (spans([head])[0], cells) for head, cells in captured.get("columns") or ()) if head],
        "broken": [span for span in spans(captured.get("broken") or ()) if span],
        # Each element with words of its own, and which ones look alike: the same tag, role and classes.
        "words": [(*span, word[2]) for word, span in zip(words, spans([word[:2] for word in words])) if span],
        "subject": subject,
        # Texts that show the main heading once more.
        "again": [span for span in spans([word[:2] for word in words]) if span and named and text[slice(*span)].split() == named],
        # Links to other addresses below the heading, each with a number for its address and whether it can be about this item.
        "links": [(*span, *link[2:]) for link, span in zip(links, spans([link[:2] for link in links])) if span],
        "addresses": [(*span, place[1]) for place, span in zip(places, spans([place[2] for place in places])) if span],
    }
    return {**page, "details": _details(page)}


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


def _details(page):
    """The rows of each list of details, such as the day, the promoter and the price of an event.

    Rows of other items lead to the same kind of address, and some to none, such as a sold out one. Details lead to
    different kinds: the day to a calendar, the promoter to a profile. Their labels look alike and are not linked.
    One linked row alone could also be the last item on sale, so it shows nothing.
    """
    lists = {}
    for mark in page["marks"]:
        if mark[3] in (CARD, LIST_ROW, TABLE_ROW):
            lists.setdefault(mark[2], []).append(mark)
    found = []
    for rows in lists.values():
        linked = [row for row in rows if any(_holds(row, link) for link in page["links"])]
        if len(linked) < 2 or 2 * len(linked) > len(rows):
            continue
        labels = [min((word for word in page["words"] if _holds(row, word)), default=None) for row in rows]
        if None in labels or len({label[2] for label in labels}) > 1 or any(
                _holds(link, label) for label in labels for link in page["links"]):
            continue
        kinds = [{_kind(place[2]) for place in page["addresses"] if _holds(row, place)} for row in linked]
        if all(kinds) and sum(map(len, kinds)) == len(set().union(*kinds)):
            found += rows
    return found


def _kind(address):
    """Addresses of one site with equally many parts can be of one kind, such as two products."""
    parts = urlsplit(address)
    return parts.netloc, len([part for part in parts.path.split("/") if part])


def _leads_elsewhere(page, item, field):
    """Whether a row or card around the field, without the item, is about something else on a page about one item.

    A card with others of its kind beside it, such as a similar product or a room, leads to an address of its own. A time,
    a size or a line of the address does not. Any other part of the page can hold a whole list, with a link in each row.
    What stands above them all is about the page. A link in a list of details does not lead to another item.
    """
    details, marks = page["details"], page["marks"]
    listed = any(_holds(row, field) for row in details)
    if not listed and any(_holds(link, field) and not link[3] for link in page["links"]):
        return True
    for mark in _around(marks, field):
        if any(_holds(row, mark) for row in details):
            continue
        links = [link for link in page["links"] if _holds(mark, link)]
        away = [link for link in links if not link[3]]
        if _holds(mark, item):
            return False
        beside = [other for other in marks if other[2] == mark[2] and other != mark]
        # Cards with different parts, such as one with a badge, are blocks. Both then have a link of their own.
        apart = mark[3] == BLOCK and not away and any(
            _holds(other, link) and link[2] not in {own[2] for own in links} for other in beside for link in page["links"])
        if links and (beside and mark[3] in (CARD, LIST_ROW, TABLE_ROW) or apart):
            # The item's own address or map can be such a card too. It shows the item's name and leads nowhere else here.
            if away or not any(_holds(mark, name) for name in page["again"]):
                return True
        elif away:  # The closest one decides. Around it stands a larger part of the page.
            away = [link for link in away if not any(_holds(row, link) for row in details)]
            return bool(away) and (len({link[2] for link in away}) < 3 or any(link[0] < field[1] for link in away))
    return False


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
        # A page about one thing can show its price, its stock or its times further down, under headings of their own.
        # Without any link below the heading, or after another reported item, nothing would show where that other item starts.
        # A name that is only a part of the heading can have another one beside it.
        if item == head and head[1] <= field[0] and any(not link[3] for link in page["links"]) and not _leads_elsewhere(page, item, field) \
                and not any(head[1] <= other[0] < field[1] for other in others):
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


def _whole_lines(text, place, words):
    """Where this part of the page shows the words as lines of their own, or None. "Dune" is no line in "Dune 2"."""
    part, wanted = text[slice(*place)], [line.split() for line in words.splitlines() if line.strip()]
    lines, at = [], place[0]
    for line in part.splitlines(keepends=True):
        if line.strip():
            lines.append((line.split(), at, at + len(line.rstrip())))
        at += len(line)
    return next(((lines[i][1], lines[i + len(wanted) - 1][2]) for i in range(len(lines) - len(wanted) + 1)
                 if wanted and [line[0] for line in lines[i:i + len(wanted)]] == wanted), None)


def shown_twice(page, text, name, items, fields, others=()):
    """The answer for an item that the page names more than once, or None. Asked when ``owner`` does not settle it.

    A quoted name stands wherever the page shows it. On a page about this item, its main heading is the item.
    A page can also show one item in two lists, such as beside a map. What the item's own row shows too is its own.
    """
    subject = page["subject"]
    if len(items) > 1:
        if subject and subject[0] in items and text[slice(*subject[0])].split() == name.split():
            return owner(page, [subject[0]], fields, others)
        return None
    if not (own := items and row_of(page, items[0])):
        return None
    copies = [(row_of(page, whole), _whole_lines(text, own, text[slice(*whole)])) for _, whole in fields]
    if not copies or not all(beside and beside != own and place and _whole_lines(text, beside, name) for beside, place in copies):
        return None
    return owner(page, items, [(place, place) for _, place in copies], others)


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
    """Whether two citations name one item: they start together, one marked row holds both, or one holds only the other's name."""
    for one in first:
        for two in second:
            row = _record(page, one, two)[0]
            short, long = sorted((one, two), key=lambda place: place[1] - place[0])
            named = any(start < short[1] and short[0] < end for start, end, _ in page["words"])
            # A name with several places can also be mentioned in the text of another item.
            if named and len(first) == len(second) == 1 and _holds(long, short) and not any(_holds(long, name) for name in _alike(page, short)):
                return True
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


def heads_list(page, item, field):
    """Whether this text stands right above the list of the item, in the part of the page that holds this list.

    Such a line, such as the title of one of two lists, is about every row below it. Another list or another title like it
    in between shows that this one ended there, also when its own list is empty.
    """
    rows = {LIST_ROW, TABLE_ROW}
    around = _around(page["marks"], item)
    row = next((mark for mark in around if mark[3] in rows), None)
    if row is None:
        return False
    start = min(mark[0] for mark in page["marks"] if mark[2] == row[2])
    outer = next((mark for mark in around if mark[2] != row[2] and _holds(mark, row) and mark[0] < start), None)
    return field[1] <= start and outer is not None and _holds(outer, field) \
        and not any(mark[3] in {CARD, *rows} and field[1] <= mark[0] and mark[1] <= start for mark in page["marks"]) \
        and not any(field[1] <= other[0] and other[1] <= start for other in _alike(page, field))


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
