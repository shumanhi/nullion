"""Read the tables of a PDF page with pdfplumber, one line per row and a bar between the columns.

Plain text loses an empty cell, so every later number in the row seems to belong to another column.
Here an empty cell is a dash. Text that runs up along a column, such as "will not operate on Fridays",
is written in that column too, in a line of its own beside the rows it runs along.
"""
from __future__ import annotations

from bisect import bisect_right
from collections import Counter

from nullion.pdf_hidden_text import is_hidden

MIN_COLUMNS = 3
MIN_ROWS = 2
MIN_BAND = 40  # points
MAX_NUMBERS = 3  # in a cell, on average. A time can be written as two.
UNSAFE_NOTE = "[The columns of a table on this page could not be read. A number can belong to another column than it seems.]"
UNREADABLE_ROW = "[This row could not be read.]"
UNCLEAR_NOTE = "[A note for this column could not be read for certain.]"
# A cell can hold spaces, such as the time 7 29. The gap to the next column is wider than a space.
_WORDS = {"keep_blank_chars": True, "x_tolerance": 1.5, "y_tolerance": 2, "char_dir_rotated": "btt", "line_dir_rotated": "ltr"}
_WITHOUT_LINES = {"vertical_strategy": "text", "horizontal_strategy": "text", "min_words_vertical": MIN_COLUMNS,
                  "text_keep_blank_chars": True, "text_x_tolerance": 1.5, "text_y_tolerance": 2}


def may_hold_table(text: str) -> bool:
    """A quick look at plain text, so ordinary pages are never searched for tables."""
    numbers = [sum(any(map(str.isdigit, word)) for word in line.split()) for line in text.splitlines()]
    # A price list has two numbers in a line, but in many lines.
    return sum(count >= MIN_COLUMNS for count in numbers) >= MIN_ROWS or sum(count >= 2 for count in numbers) >= 4


def page_tables(page, hidden=frozenset()) -> tuple[list[tuple[tuple, str]], bool]:
    """Return the place and text of each table on a pdfplumber page, and whether one was unsafe to read.

    `hidden` holds the letters that the page cuts off, from pdf_hidden_text.
    """
    left, top, right, bottom = page.bbox
    page = page.filter(lambda item: _inside(item, (left, top, right, bottom)) and not (
        hidden and item["object_type"] == "char" and is_hidden(hidden, item)))
    found = [table for table in page.find_tables() if _is_table(table)]
    # Lines of a frame can look like a table. The parts of the page without one are read by their gaps.
    start, bands = top, []
    for table in sorted(found, key=lambda table: table.bbox[1]):
        bands.append((start, table.bbox[1]))
        start = max(start, table.bbox[3])
    for upper, lower in [*bands, (start, bottom)]:
        if lower - upper > MIN_BAND:
            found.extend(table for table in page.crop((left, upper, right, lower)).find_tables(_WITHOUT_LINES)
                         if _is_table(table))
    tables, unsafe = [], False
    for table in found:
        left, top, right, bottom = table.bbox
        # Without lines, the last column can end before its last letter does.
        box = (left - 3, top, right + 3, bottom)
        part = page.filter(lambda item, box=box: _inside(item, box))
        mixed = _overlapping_letters(part.chars)
        if 4 * _heights(mixed) > _heights([(char["top"] + char["bottom"]) / 2 for char in part.chars]):
            unsafe = True
            continue
        # Bold letters are sometimes drawn twice.
        inside = part.dedupe_chars().extract_words(**_WORDS)
        cut = [char for char in page.chars if not char["upright"] and not _inside(char, box) and not char["text"].isspace()]
        if text := _table_text(inside, table, mixed, cut):
            box = (min([left, *(word["x0"] for word in inside)]), top,
                   max([right, *(word["x1"] for word in inside)]), bottom)
            tables.append((box, text))
    return sorted(tables, key=lambda table: table[0][1]), unsafe


def _is_table(table):
    if len(table.rows) < MIN_ROWS or len(_columns(table)) < MIN_COLUMNS:
        return False
    # A frame around several columns is no table. Its cells hold a whole row each.
    texts = [text.split() for row in table.extract(**_WORDS) for text in row if text]
    numbers = [count for words in texts if (count := sum(any(map(str.isdigit, word)) for word in words))]
    return bool(numbers) and sum(numbers) / len(numbers) <= MAX_NUMBERS


def _inside(item, box):
    left, top, right, bottom = box
    return left <= (item["x0"] + item["x1"]) / 2 <= right and top <= (item["top"] + item["bottom"]) / 2 <= bottom


def _overlapping_letters(chars) -> list[float]:
    """The height of each letter that lies on another one.

    Some files keep hidden text under the visible page. Its letters mix with the real ones.
    """
    seen, covered = {}, []
    for char in chars:
        if char["text"].isspace():
            continue
        x, y = (char["x0"] + char["x1"]) / 2, (char["top"] + char["bottom"]) / 2
        near = max(min(char["width"], char["height"]) / 3, 0.1)
        cell = (int(x // 4), int(y // 4))
        if any(abs(x - other_x) < near and abs(y - other_y) < near and char["text"] != text
               for column in (-1, 0, 1) for row in (-1, 0, 1)
               for other_x, other_y, text in seen.get((cell[0] + column, cell[1] + row), ())):
            covered.append(y)
        seen.setdefault(cell, []).append((x, y, char["text"]))
    return covered


def _heights(middles) -> int:
    """About how many rows these letters stand on. A stray letter or two is not a row."""
    return sum(count > 2 for count in Counter(int(middle // 4) for middle in middles).values())


def _columns(table):
    """The left edge of each column."""
    edges = []
    for left in sorted(cell[0] for cell in table.cells):
        if not edges or left - edges[-1] > 1:
            edges.append(left)
    return edges


def _table_text(words, table, mixed=(), cut=()):
    edges = _columns(table)

    def column(word):
        # A heading over several columns stays in one piece, in the first of them.
        cell = next((cell for cell in table.cells if _inside(word, cell)), None)
        x = cell[0] if cell else (word["x0"] + word["x1"]) / 2
        return max(bisect_right(edges, x + 1) - 1, 0)

    rows = []
    for word in sorted((word for word in words if word["upright"]), key=lambda word: word["top"] + word["bottom"]):
        middle = (word["top"] + word["bottom"]) / 2
        if not rows or middle - rows[-1][0] > (word["bottom"] - word["top"]) / 2:
            rows.append((middle, []))
        rows[-1][1].append(word)
    rows = [(middle, cells) for (middle, _), cells in zip(rows, _cells([words for _, words in rows], column))]
    splits = _shared_columns([cells for _, cells in rows])
    # One row with letters on top of each other says so. The other rows can still be read.
    rows = [(middle, {0: [{"text": UNREADABLE_ROW, "x0": 0}]} if sum(
        abs(y - middle) <= max(word["bottom"] - word["top"] for words in cells.values() for word in words) / 2
        for y in mixed) >= 3 else cells) for middle, cells in rows]
    places = [(at, part) for at in range(len(edges)) for part in range(len(splits.get(at, ())) + 1)]

    def line(cells):
        written = {}
        for at, words in cells.items():
            for word in sorted(words, key=lambda word: word["x0"]):
                part = bisect_right(splits.get(at, ()), (word["x0"] + word["x1"]) / 2) if "x1" in word else 0
                written.setdefault((at, part), []).extend(word["text"].split())
        return [" ".join(written.get(place, ())) for place in places]

    lines, notes = [], _notes([word for word in words if not word["upright"]], cut, column)
    for middle, cells in rows:
        while notes and notes[0][0] < middle:
            lines.append(line(notes.pop(0)[1]))
        lines.append(line(cells))
    lines.extend(line(cells) for _, cells in notes)
    used = [at for at in range(len(places)) if any(line[at] for line in lines)]
    return "\n".join("|".join(line[at] or "-" for at in used) for line in lines) if len(used) >= MIN_COLUMNS else ""


def _cells(rows, column) -> list[dict[int, list]]:
    """The words of each row by their column. Numbers that end at the same place stand in one column.

    Without lines, the edge of a column is only a guess. It can run through a number that is wider than the one above it.
    """
    groups, end = [], None
    for word, row in sorted(((word, at) for at, row in enumerate(rows) for word in row if any(map(str.isdigit, word["text"]))),
                            key=lambda found: found[0]["x1"]):
        if end is None or word["x1"] - end > 0.5:
            groups.append([])
        groups[-1].append((word, row))
        end = word["x1"]
    placed, taken = {}, set()
    votes = [(Counter(column(word) for word, _ in group), group) for group in groups]
    # A group on an edge takes the column that the clear ones beside it leave free.
    for found, group in sorted(votes, key=lambda vote: len(vote[0])):
        ranked = [place for place, _ in found.most_common()]
        place = next((place for place in ranked if not any((row, place) in taken for _, row in group)), ranked[0])
        taken.update((row, place) for _, row in group)
        placed.update((id(word), place) for word, _ in group)
    cells = [{} for _ in rows]
    for at, row in enumerate(rows):
        for word in row:
            cells[at].setdefault(placed.get(id(word), column(word)), []).append(word)
    return cells


def _notes(words, cut, column) -> list[tuple[float, dict[int, list]]]:
    """The notes that run up along the columns, from top to bottom: where each group ends, and the note of each column.

    A page can hold two timetables, one below the other. A note of the first one says nothing about a train of the second.
    A note stays whole, or it is marked as unclear: half of "will not operate" says the opposite. That goes for pieces
    with a wide gap or out of line, and for a note that the edge of the table cuts (``cut`` holds the letters outside).
    """
    done, near = [], []
    for word in sorted(words, key=lambda word: word["x0"]):
        note = {**{side: word[side] for side in ("x0", "x1", "top", "bottom")}, "words": [word], "unclear": False}
        # Later words stand further right, so a note that this one no longer reaches is over.
        done += [other for other in near if other["x1"] + (word["x1"] - word["x0"]) < word["x0"]]
        near = [other for other in near if other["x1"] + (word["x1"] - word["x0"]) >= word["x0"]]
        while found := next(((other, sure) for other in near if (sure := _one_note(note, other)) is not None), None):
            other, sure = found
            near = [rest for rest in near if rest is not other]
            note = {"x0": min(note["x0"], other["x0"]), "x1": max(note["x1"], other["x1"]), "top": min(note["top"], other["top"]),
                    "bottom": max(note["bottom"], other["bottom"]), "words": note["words"] + other["words"],
                    "unclear": note["unclear"] or other["unclear"] or not sure}
        near.append(note)
    groups, placed = [], {}
    for note in done + near:
        # Two notes close together in one column can be one note with wide lines.
        for other in placed.setdefault(column(note), []):
            if _one_note(note, other, beside=1) is not None:
                note["unclear"] = other["unclear"] = True
        placed[column(note)].append(note)
    for note in sorted(done + near, key=lambda note: note["top"]):
        unclear = note["unclear"] or any(_one_note(word, char) is not None for char in cut for word in note["words"])
        # Lines from left to right, each one from the bottom up.
        text = UNCLEAR_NOTE if unclear else " ".join(word["text"] for word in _reading_order(note["words"]))
        at = column(note)
        if not groups or note["top"] > groups[-1][0] or at in groups[-1][1]:
            groups.append((note["bottom"], {}))
        groups[-1] = (max(groups[-1][0], note["bottom"]), groups[-1][1])
        groups[-1][1][at] = [{"x0": note["x0"], "x1": note["x1"], "text": text}]
    return groups


def _one_note(one, other, beside=0.35):
    """Whether two pieces of upright text are one note: True, False if that is unclear, and None if they are apart."""
    parts = [*one.get("words", [one]), *other.get("words", [other])]
    letter = min(part["x1"] - part["x0"] for part in parts)
    across = max(one["x0"], other["x0"]) - min(one["x1"], other["x1"])  # below zero, they share this much of the width
    along = max(one["top"], other["top"]) - min(one["bottom"], other["bottom"])
    if across > beside * letter or along > 8 * letter:
        return None
    if across <= -0.7 * letter:
        # The same line, or a line inside this note. Two single pieces on top of each other can't both be right.
        return along <= 2 * letter and (len(parts) > 2 or along >= -letter / 2)
    # The next line of a note stands close beside it and runs along the same rows.
    return across >= -0.2 * letter and along < 0


def _reading_order(words):
    lines = []
    for word in sorted(words, key=lambda word: word["x0"]):
        if not lines or word["x0"] - lines[-1][-1]["x0"] > 0.5 * (word["x1"] - word["x0"]):
            lines.append([])
        lines[-1].append(word)
    return [word for line in lines for word in sorted(line, key=lambda word: -word["bottom"])]


def _shared_columns(rows) -> dict[int, list[float]]:
    """Where to divide a column in which some row has two numbers side by side, such as two departure times."""
    splits = {}
    for at in {at for cells in rows for at, words in cells.items() if len(words) > 1}:
        spans = []
        for left, right in sorted((word["x0"], word["x1"]) for cells in rows for word in cells.get(at, ())
                                  if any(map(str.isdigit, word["text"]))):
            if spans and left <= spans[-1][1]:
                spans[-1][1] = max(right, spans[-1][1])
            else:
                spans.append([left, right])
        if len(spans) > 1:
            splits[at] = [(before[1] + after[0]) / 2 for before, after in zip(spans, spans[1:])]
    return splits
