"""Finding words in the pages that a visit has read. It reads captures only, and decides nothing about them."""
from __future__ import annotations

import json
from bisect import bisect_left, bisect_right
from itertools import accumulate

from nullion.captured_rows import PART

MAX_PAGE_QUERIES = 6
# A search shows the whole marked row around a hit up to this size. A larger one is a wrapper.
SEARCH_ROW_CHARACTERS = 1500
# What the other pages and the closest lines may add to one search, together.
OTHER_PAGES, OTHER_PAGE_CHARACTERS = 3, 2400
CLOSEST_LINES, CLOSEST_LINE_CHARACTERS = 3, 300
BEFORE_A_LATER_CHOICE = ("A date, filter or other choice changed after this page. What it shows, such as a price or free places, "
                         "may not hold any more. Check it on a newer page, unless it is the choice itself.")


def search_visit(pages, source_id, start_line, start_control, queries):
    """What this page shows for the queries, and what the other pages of the visit show for them.

    Without the other pages, a fact that stands on several of them is looked up on each one in turn.
    """
    found = _search_page(pages[source_id], source_id, start_line, start_control, queries)
    known = {" ".join(row["text"].split()) for row in found["text_lines"]}
    here = {row["query"] for row in found["query_matches"] if row["total_line_matches"]
            or row["total_control_matches"] and not row.get("only_among_choices")}
    elsewhere, shown, unshown, remaining = [], set(here), {}, OTHER_PAGE_CHARACTERS
    others = _other_pages(pages, source_id)
    for page, number in others:
        lines = {}
        for term in (row["query"] for row in found["query_matches"]):
            index = next((at for at, line in enumerate(page["text_lines"]) if term.casefold() in line.casefold()), None)
            if index is None:
                continue
            line = page["text_lines"][index]
            text = " ".join(line.split())
            if text not in known:
                if len(line) > remaining or len(elsewhere) == OTHER_PAGES:
                    unshown.setdefault(term, []).append(number)
                    continue
                known.add(text)
                lines[index] = line
                remaining -= len(line)
            shown.add(term)
        if lines:
            earlier = page.get("choices_made", 0) < pages[-1].get("choices_made", 0)
            elsewhere.append({"source_id": number, "title": page["title"],
                              **({"before_a_later_choice": BEFORE_A_LATER_CHOICE} if earlier else {}),
                              "text_lines": [{"index": index, "text": lines[index]} for index in sorted(lines)]})
    if elsewhere:
        found["on_other_pages"] = elsewhere
    # Every page that has a word and found no room here is named, also when another page shows the word.
    if unshown:
        found["also_on"] = unshown
    missing = [row["query"] for row in found["query_matches"] if row["query"] not in shown and row["query"] not in unshown]
    if closest := _closest_lines([(pages[source_id], source_id), *others], missing, remaining):
        found["closest_lines"] = closest
    return found


def _other_pages(pages, source_id):
    """The other pages, newest first. A page that was captured several times without a change counts once."""
    seen, others = {tuple(pages[source_id]["text_lines"])}, []
    for number in range(len(pages) - 1, -1, -1):
        text = tuple(pages[number]["text_lines"])
        if text not in seen:
            seen.add(text)
            others.append((pages[number], number))
    return others


def _closest_lines(pages, queries, remaining):
    """The best lines for words that stand nowhere as written, ranked. A line here is a lead, not a match."""
    if not queries:
        return []
    from nullion.research_ranking import PassageIndex

    places = [(number, at, line) for page, number in pages for at, line in enumerate(page["text_lines"])
              if line.strip() and at not in page.get("menu_lines", ())]
    index = PassageIndex(line for _, _, line in places)
    ranked = {}
    for query in queries:
        scores = index.scores(query)
        ranked[query] = sorted(scores, key=lambda row: (-scores[row], row))[:CLOSEST_LINES]
    closest = {}
    # The best line of every query comes before the second one of any.
    for turn in range(CLOSEST_LINES):
        for query, rows in ranked.items():
            if turn < len(rows):
                number, at, line = places[rows[turn]]
                row = {"source_id": number, "index": at, **_around_the_words(line, query)}
                if len(row["text"]) <= remaining:
                    closest.setdefault(query, []).append(row)
                    remaining -= len(row["text"])
    return [{"query": query, "lines": lines} for query, lines in closest.items()]


def _around_the_words(line, query):
    """A long line, cut to the part around the first word of the query that it has."""
    if len(line) <= CLOSEST_LINE_CHARACTERS:
        return {"text": line}
    folded = line.casefold()
    first = min((at for word in query.casefold().split() if (at := folded.find(word)) >= 0), default=0)
    start = max(0, min(first - CLOSEST_LINE_CHARACTERS // 3, len(line) - CLOSEST_LINE_CHARACTERS))
    return {"text": line[start:start + CLOSEST_LINE_CHARACTERS], "truncated": True}


def _rows_around(page, line_indexes):
    """The lines of the marked row around each of these lines, as large as a view can still show it whole."""
    text, marks = page.get("visible_text") or "", page.get("marks") or ()
    if not marks:
        return []
    starts = [0, *accumulate(len(line) for line in text.splitlines(keepends=True))]
    rows = []
    for index in line_indexes:
        line = page["text_lines"][index]
        place = starts[index] + len(line) - len(line.lstrip()), starts[index] + len(line.rstrip())
        around = [mark[:2] for mark in marks
                  if mark[3] != PART and mark[0] <= place[0] and place[1] <= mark[1] and mark[1] - mark[0] <= SEARCH_ROW_CHARACTERS]
        if around:
            start, end = max(around, key=lambda row: row[1] - row[0])
            row = range(bisect_right(starts, start) - 1, bisect_left(starts, end))
            if row not in rows:
                rows.append(row)
    return rows


def _search_page(page, source_id, start_line, start_control, queries):
    from .browser_use_adapter import _browser_control_preview, _visible_batch

    text_lines = page["text_lines"]
    searchable_lines = [line.casefold() for line in text_lines[start_line:]]
    controls = {index: _browser_control_preview({**control, "control_index": index})
                for index, control in enumerate(page.get("controls", ())) if index >= start_control}
    searchable_controls, options = {}, {}
    for index, row in controls.items():
        if row.get("visible") is True:
            fields = [row.get(key) for key in ("label", "text", "value")]
        elif row.get("tag") == "SELECT":
            fields = [row.get("label"), row.get("value")]  # Its site often draws its own menu over a hidden one.
        else:
            continue
        options[index] = [option for option in page["controls"][index].get("options") or () if not option.get("disabled")]
        for option in row.get("selected_options", ()):
            fields.extend((option.get("text"), option.get("value")))
        searchable_controls[index] = [field.casefold() for field in fields if isinstance(field, str)]
    matches, only_among_choices = [], set()
    terms = list(dict.fromkeys(queries))
    terms, not_searched = terms[:MAX_PAGE_QUERIES], terms[MAX_PAGE_QUERIES:]
    for query in terms:
        needle = query.casefold()
        line_hits = [index for index, line in enumerate(searchable_lines, start_line) if needle in line]
        named = [index for index, fields in searchable_controls.items() if any(needle in field for field in fields)]
        # A word can stand in many long lists, such as countries. A control of that name comes before them.
        listed = [index for index in searchable_controls if index not in named
                  and any(needle in option["text"].casefold() for option in options[index])]
        only_among_choices.update({query} if listed and not named else ())
        # Reading on goes by the place on the page, or the same named ones would come first again.
        matches.append((query, line_hits, sorted(named + listed) if start_control else named + listed))

    # Budget direct hits from all terms first. An early common term may
    # have many hits and must not crowd out an unrelated filter or result.
    line_indexes = [hits[0] for _, hits, _ in matches if hits]
    line_indexes.extend(index for _, hits, _ in matches for index in hits[1:5])
    line_indexes.extend(index for _, hits, _ in matches for hit in hits[:5]
                        for index in range(max(start_line, hit - 3), min(len(text_lines), hit + 4)))
    # A price can stand far below the name in its row, so each hit also brings the rest of its own marked row.
    rows = _rows_around(page, [hit for _, hits, _ in matches for hit in hits])
    line_indexes.extend(index for row in rows for index in row if index >= start_line)
    lines = {}
    remaining = 10000
    for index in dict.fromkeys(line_indexes):
        line = text_lines[index]
        if len(line) <= remaining:
            lines[index] = line
            remaining -= len(line)

    control_indexes = [hits[0] for _, _, hits in matches if hits]
    control_indexes.extend(index for _, _, hits in matches for index in hits[1:8])
    control_rows = {}
    remaining = 6000
    for index in dict.fromkeys(control_indexes):
        row = controls[index]
        # The exact value is what selects an option, and the preview leaves the options out.
        found = [{"text": option["text"], "value": option["value"]} for option in options[index]
                 if any(query.casefold() in option["text"].casefold() for query in terms)]
        row = {**row, **({"matching_option_count": len(found)} if found else {})}
        choices = _visible_batch(found[:8], 1200)
        if found and len(json.dumps(choices, ensure_ascii=False)) <= 1250:
            with_choices = {**row, "matching_options": choices}
            row = with_choices if len(json.dumps(with_choices, ensure_ascii=False)) <= remaining else row
        cost = len(json.dumps(row, ensure_ascii=False))
        if cost <= remaining:
            control_rows[index] = row
            remaining -= cost

    shown = sorted(lines)
    gaps = [[left + 1, right - 1] for left, right in zip(shown, [*shown[1:], len(text_lines)]) if right - left > 1]
    return {
        "source_id": source_id, "source_url": page["url"], "title": page["title"],
        "line_count": len(text_lines),
        # These are only the lines near matches. A list can continue in what was left out.
        "largest_line_gaps_not_shown": sorted(sorted(gaps, key=lambda gap: gap[0] - gap[1])[:8]),
        "text_lines": [{"index": index, "text": lines[index]} for index in sorted(lines)],
        "controls": list(control_rows.values()),
        "query_matches": [
            {"query": query, "total_line_matches": len(line_hits),
             "matched_line_indices": [index for index in line_hits if index in lines],
             "next_match_start_line": next((i for i in line_hits if i not in lines and i > start_line), None),
             "total_control_matches": len(control_hits),
             "next_control_index": min((i for i in control_hits if i not in control_rows and i > start_control), default=None),
             "matched_control_indices": [index for index in control_hits if index in control_rows],
             **({"only_among_choices": True} if query in only_among_choices else {})}
            for query, line_hits, control_hits in matches
        ],
        **({"queries_not_searched": not_searched} if not_searched else {}),
    }
