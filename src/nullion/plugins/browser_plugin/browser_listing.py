"""Tell whether a report stopped in the middle of a list the page shows.

Rows are compared by shape only, such as a time or a price with its digits
removed, so this holds for any language and any site. It never decides which
rows are relevant. It finds rows of the same list that were not in front of the
model when it reported. A row that was only on screen earlier does not count,
because each decision sees one view.
"""
from __future__ import annotations

import re

MIN_LISTING_ROWS = 3
# Similar text further away belongs to another part of the page, such as a list of suggestions.
MAX_LINES_BETWEEN_ROWS = 40


def row_shape(line):
    """The line with its numbers masked, or None for a line that cannot identify a list."""
    text = " ".join(str(line).casefold().split())
    if len(text) > 120:
        return None
    shape = re.sub(r"\d+", "0", text)
    return shape if "0" in shape and re.search(r"[^\d\s]", shape) else None


def _cited_lines(lines, observations, shown):
    """Lines the reported facts came from. A repeated text counts only where nothing else locates the report."""
    located, repeated = set(), []
    for row in observations:
        if selection := row.get("text_selection"):
            located.update(range(selection["start_line"], min(selection["end_line"] + 1, len(lines))))
            continue
        for part in str(row.get("quote") or "").splitlines():
            hits = [index for index, line in enumerate(lines) if part.strip() and line.strip() == part.strip()]
            if len(hits) == 1:
                located.add(hits[0])
            elif hits:
                repeated.append(next((index for index in hits if index in shown), hits[0]))
    return located if any(row_shape(lines[index]) for index in located) else located | set(repeated)


def _rows_by_shape(lines):
    shapes = {}
    for index, line in enumerate(lines):
        if shape := row_shape(line):
            shapes.setdefault(shape, []).append(index)
    return {shape: rows for shape, rows in shapes.items() if len(rows) >= MIN_LISTING_ROWS}


def goes_on(lines, cut):
    """Whether rows of one list stand on both sides of this cut."""
    return any(rows[0] < cut <= rows[-1] for rows in _rows_by_shape(lines).values())


def _lead(lines, rows):
    """The text above a list, and how many lines one of its rows takes."""
    filled = [index for index, line in enumerate(lines) if line.strip()]
    places = [filled.index(index) for index in rows]
    return ([" ".join(lines[index].split()) for index in filled[:places[0]]],
            min(after - before for before, after in zip(places, places[1:])))


def unreported_page(lines, other, observations, reviewed):
    """The first unreviewed row when ``other`` is another page of the list reported from ``lines``.

    The text above both lists has to be the same, apart from the first row's own
    lines. Another date or place changes it, so that search is a different list.
    A page whose rows all show again on the reported page adds nothing.
    """
    cited, here = _cited_lines(lines, observations, reviewed), _rows_by_shape(other)
    for shape, rows in _rows_by_shape(lines).items():
        if shape not in here or not cited.intersection(rows):
            continue
        if {other[index].strip() for index in here[shape]} <= {lines[index].strip() for index in rows}:
            continue
        (above, size), (other_above, other_size) = _lead(lines, rows), _lead(other, here[shape])
        same = next((place for place, pair in enumerate(zip(above, other_above)) if pair[0] != pair[1]),
                    min(len(above), len(other_above)))
        if same and len(above) - same <= size and len(other_above) - same <= other_size:
            return next((index for index in here[shape] if index not in reviewed), None)
    return None


def _same_list(rows, used, place):
    """The rows that a chain of close neighbours joins to a used one. A list goes on past the rows already read."""
    parts = []
    for index in rows:
        if parts and place[index] - place[parts[-1][-1]] <= MAX_LINES_BETWEEN_ROWS:
            parts[-1].append(index)
        else:
            parts.append([index])
    return [index for part in parts if used.intersection(part) for index in part]


def listing_coverage(lines, observations, reviewed):
    """Counts for the list the reported rows belong to, or None when they belong to none.

    ``next_unread_line`` is the first row of the same list that was not in view
    when a report was made. The list is read completely only when none is left.
    """
    cited = _cited_lines(lines, observations, reviewed)
    # Blank lines say nothing about how far apart two rows are.
    place, count = [], 0
    for line in lines:
        place.append(count)
        count += bool(line.strip())
    found, read, reported, unread = 0, 0, 0, []
    for rows in _rows_by_shape(lines).values():
        used = cited.intersection(rows)
        if not used:
            continue
        found += len(rows)
        read += sum(index in reviewed or index in cited for index in rows)
        reported += len(used)
        unread.extend(index for index in _same_list(rows, used, place) if index not in reviewed and index not in cited)
    if not found:
        return None
    return {"similar_rows_on_page": found, "similar_rows_read": read, "similar_rows_reported": reported,
            **({"next_unread_line": min(unread)} if unread else {})}
