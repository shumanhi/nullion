"""Tell when a later report names an item that is already kept, and keep each item once.

A model sees one page at a time, so it can read a page of a list again and
report the same rows. Two reports name one item only when they cite the same
marked row, on one capture or on two captures that agree from the top of the
page to the end of that row, form fields, chosen options and page number included. Any
difference, such as another date or price, keeps both.
"""
from __future__ import annotations

from nullion.captured_rows import CARD, LIST_ROW, TABLE_ROW, row_of, same_row, text_spans

# What changes when a page is read again, although nothing about the page did.
_UNSTABLE = {"node_ref", "id"}


def _line_end(text, place):
    end = text.find("\n", place)
    return len(text) if end < 0 else end


def _controls_before(page, end):
    """The controls that can say what the text up to here is about. One without a place counts too."""
    places = page.get("control_places") or ()
    return [(index, {key: value for key, value in control.items() if key not in _UNSTABLE})
            for index, control in enumerate(page.get("controls") or ())
            if index >= len(places) or places[index] is None or places[index][0] < end]


def agrees(page, other, end):
    """Whether two captures show the same from the top to the end of the line at this place.

    The address can differ when the task only turned pages in between, such as by ``?page=1``.
    Two pages of a list can start with the same row, so every page navigation has to show the
    same number. Where a number is not known, the whole text has to be the same.
    """
    text, text_there = page.get("visible_text") or "", other.get("visible_text") or ""
    numbers, numbers_there = ([pager.get("number") for pager in held.get("pager") or ()] for held in (page, other))
    known = bool(numbers) and all(numbers)
    same = numbers == numbers_there and (known or text == text_there) and (
        page["url"].removesuffix("#") == other["url"].removesuffix("#") or (
            known and page.get("list_from") is not None and page["list_from"] == other.get("list_from")))
    end = _line_end(text, end)
    return same and bool(end) and _line_end(text_there, end) == end and text[:end] == text_there[:end] and [
        state for _, state in _controls_before(page, end)] == [state for _, state in _controls_before(other, end)]


def page_number(page):
    return next((pager["number"] for pager in page.get("pager") or () if pager.get("number")), None)


def _rows(page, start):
    """The texts of the rows of the list that starts here."""
    group = next((mark[2] for mark in page.get("marks") or () if mark[0] == start), None)
    return [page["visible_text"][mark[0]:mark[1]] for mark in page.get("marks") or () if group is not None and mark[2] == group]


def page_navigation(page, pagers):
    """The page navigations of this capture.

    Numbers outside a navigation element count only behind the last row of the main list, and only if no other numbers stand
    there. A number of guests stands above the list, and sizes stand in its rows.
    """
    places = text_spans(page["visible_text"], [pager["at"] is not None and (pager["at"], pager["end"]) or None for pager in pagers])
    pagers = [{**pager, "at": place and place[0], "end": place and place[1]} for pager, place in zip(pagers, places)]
    rows = _main_rows(page)
    bare = [pager for pager in pagers if pager.get("bare") and rows and pager["at"] is not None and pager["at"] >= max(mark[1] for mark in rows)]
    alike = {(pager["number"], *(number for number, _ in pager["numbered"])) for pager in bare}
    return [pager for pager in pagers if not pager.get("bare")] + (bare[-1:] if len(alike) == 1 else [])


def turned_the_page(before, after):
    """Whether a press on such numbers showed another page of the list: another number, and mostly other items.

    Another number of guests or rooms shows the same items again, with other prices.
    """
    if not page_number(before) or not page_number(after) or page_number(before) == page_number(after):
        return False
    old, new = ({page["visible_text"][mark[0]:mark[1]].strip().split("\n")[0] for mark in _main_rows(page)} for page in (before, after))
    return bool(old and new) and len(old & new) * 2 < min(len(old), len(new))


def _chosen(page, start):
    """The fields and marked choices above the list that starts here, without its page numbers."""
    pagers = [(pager["at"], pager["end"]) for pager in page.get("pager") or () if pager.get("end") is not None]
    places, around = page.get("control_places") or (), page.get("control_around") or ()
    chosen = []
    for index, control in enumerate(page.get("controls") or ()):
        place = next((held[index] for held in (places, around) if index < len(held) and held[index]), None)
        if place is None or place[0] < start and not any(at <= place[0] and place[1] <= end for at, end in pagers):
            chosen.append({key: control.get(key) for key in ("tag", "label", "text", "value", "selected", "checked")})
    return chosen


def _switched_on(control):
    """Whether this is a choice that is on, or a menu with a value. A typed text says nothing about the results yet."""
    if control.get("disabled"):
        return False
    return control.get("checked") in (True, "true") or control.get("selected") in (True, "true") \
        or control.get("tag") == "SELECT" and bool(str(control.get("value") or "").strip())


def _control_name(control):
    """How a control is known again in another view: by its id or name, or else by its words."""
    words = " ".join(str(control.get("label") or control.get("text") or "").split())
    return control.get("tag"), control.get("role"), control.get("id") or control.get("name") or words


def _same_control(page, control):
    """The places in the page's controls of the one that ``control`` shows."""
    return [index for index, row in enumerate(page.get("controls") or ()) if _control_name(row) == _control_name(control)]


def _main_rows(page):
    """The marks of the longest list with several lines in each row."""
    lists = {}
    for mark in page.get("marks") or ():
        if mark[3] in {CARD, LIST_ROW, TABLE_ROW}:
            lists.setdefault(mark[2], []).append(mark)
    lists = [rows for rows in lists.values() if len(rows) > 1 and any("\n" in page["visible_text"][row[0]:row[1]] for row in rows)]
    return max(lists, key=lambda rows: sum(row[1] - row[0] for row in rows), default=[])


def _main_list(page):
    """The rows of that list as text, or None."""
    return [page["visible_text"][mark[0]:mark[1]] for mark in _main_rows(page)] or None


def _changed_the_list(pages, control):
    """Whether switching this on is what changed the list in ``pages``, the views up to the first item.

    True if it was on from the start. Between the last view of the list without it and the first one where a row is gone,
    nothing else may have changed, such as the order. Other boxes may be ticked with it, because a panel applies all of
    them together. A box ticked after this one, which changed nothing yet, can be what changed the rows.
    """
    def switched_off(page):
        found = _same_control(page, control)
        return any(not _switched_on(page["controls"][index]) for index in found) if found else _main_list(page) is not None

    def states(page):
        held = {}
        for row in page.get("controls") or ():
            if row.get("role") == "slider":
                continue  # Its ends follow the results, such as the highest price among them.
            value = str(row.get("value") or "") if row.get("tag") in {"INPUT", "SELECT", "TEXTAREA"} else ""
            held.setdefault(_control_name(row), []).append((row.get("checked"), row.get("selected"), value))
        return held

    start = next((index for index in range(len(pages) - 1, -1, -1) if switched_off(pages[index])), None)
    if start is None:
        return True
    was = _main_list(pages[start])
    later = range(start + 1, len(pages))
    at = next((index for index in later if (rows := _main_list(pages[index])) is not None and set(was or ()) - set(rows)), None)
    if at is None or not any(_switched_on(pages[at]["controls"][index]) for index in _same_control(pages[at], control)):
        return False
    before, last, after = states(pages[start]), states(pages[at - 1]), states(pages[at])

    def ticked(view, name):
        return name[1] in {"checkbox", "switch"} and bool(view.get(name)) and all(checked in (True, "true") for checked, *_ in view[name])
    waited = at - 1 > start and any(_switched_on(pages[at - 1]["controls"][index]) for index in _same_control(pages[at - 1], control))
    return all(before[name] == after[name] or ticked(after, name) and (not waited or ticked(last, name))
               for name in before.keys() & after.keys())


def applies_to_list(pages, source_id, control_index, items):
    """Whether a switched-on filter is one that the list with all these ``items`` was made with. False when unsure.

    ``items`` are ``(source_id, start of the item)``. The filter stands before the list, not in a row or a card of it. It
    was on in every view that an item was read from, and no other list comes between. When this run switched it on, that is
    what changed the rows. A filter that was ticked in a panel and not applied yet leaves them as they were.
    """
    control = pages[source_id]["controls"][control_index]
    if not items or not _switched_on(control):
        return False
    shown = {}
    for at, start in items:
        page = pages[at]
        found = _same_control(page, control)
        rows = _rows(page, start)
        # The item can stand in a small block inside its row. The list starts with its first row.
        group = next((mark[2] for mark in page.get("marks") or () if mark[0] == start), None)
        start = min((mark[0] for mark in page.get("marks") or () if mark[2] == group), default=start)
        if len(found) != 1 or len(rows) < 2 or not _switched_on(page["controls"][found[0]]):
            return False
        places = (page.get("control_places") or (), page.get("control_around") or ())
        place = next((held[found[0]] for held in places if found[0] < len(held) and held[found[0]]), None)
        if place is None or place[1] > start or shown.setdefault(at, rows) != rows:
            return False
        # A choice in a row with more text, such as a saved item in another list above, is about that row.
        around = min(((mark[1] - mark[0], mark) for mark in page.get("marks") or () if mark[3] in {CARD, LIST_ROW, TABLE_ROW}
                      and mark[0] <= place[0] and place[1] <= mark[1]), default=None)
        if around and len([line for line in page["visible_text"][slice(*around[1][:2])].splitlines() if line.strip()]) > 2:
            return False
        # A second list can hold what does not fit the filter, such as other places nearby.
        before = {}
        for mark in page.get("marks") or ():
            if place[1] <= mark[0] and mark[1] <= start and mark[3] in {CARD, LIST_ROW, TABLE_ROW} \
                    and len([line for line in page["visible_text"][slice(*mark[:2])].splitlines() if line.strip()]) > 2:
                before[mark[2]] = before.get(mark[2], 0) + 1
        if any(count > 1 for count in before.values()):
            return False
    return _changed_the_list(pages[:min(shown) + 1], control)


def same_list(pages, starts):
    """The last captures of ``pages`` that show one list, back to the first change that is not its page number.

    ``starts`` are the places where a reported list starts. The caller leaves out
    the captures before any other action. The site can still drop a filter when it
    turns the page, so the text and the choices above the list have to stay the
    same, and a page that shows again has to show the same rows.
    """
    now = pages[-1]
    start = next((start for start in sorted(starts, reverse=True) if _rows(now, start)), None)
    held, rows = [], {}
    for page in reversed(pages if start is not None else ()):
        shown, number = _rows(page, start), page_number(page)
        # With two page navigations, nothing says which one belongs to the list.
        if not shown or len(page.get("pager") or ()) > 1 or page["visible_text"][:start] != now["visible_text"][:start] \
                or _chosen(page, start) != _chosen(now, start):
            break
        if rows.setdefault(number, shown) != shown:
            return [now]  # The list changed somewhere on the way here.
        held.append(page)
    return held[::-1]


def _label_words(label):
    return set(str(label or "").casefold().replace("_", " ").split())


def _moved(row, cite, page, source_id):
    """The same fact, cited from an earlier capture that shows it in the same place. None when that is not certain."""
    ends = [span[1] for span in (*cite.spans, *([cite.control_place] if cite.control_place else ()))]
    if not ends or cite.kind == "captured_dom_attribute" or not agrees(cite.page, page, max(ends)):
        return None
    row = {**row, "source_id": source_id, "source_url": page["url"], "evidence_path": page["path"], "captured_at": page["captured_at"]}
    row.pop("covers_main_document", None)
    row.pop("main_document_text", None)
    if len(page["visible_text"]) <= 4000:
        row["main_document_text"] = page["visible_text"]
    if selection := row.get("text_selection"):
        row["text_selection"] = {**selection, "source_id": source_id}
    if (index := row.get("control_index")) is not None:
        end = _line_end(page["visible_text"], max(ends))
        here = [at for at, _ in _controls_before(cite.page, end)]
        if index not in here:
            return None
        row["control_index"] = _controls_before(page, end)[here.index(index)][0]
    return row


def without_repeats(observations, cites, places, reports):
    """Each item once, with the facts of every report about it.

    ``cites`` and ``places`` give, for each row, its citation and the places where
    its value can stand on that page. ``reports`` says which report a row came from:
    two items of one report are two items. Returns the rows and, for each item by its
    old index, the row that has it now.
    """
    def marked(index):
        return {"marks": (), "words": (), **cites[index].page}

    def place_of(index, row):
        """The one place of this value. A value shown several times stands in the row of its item."""
        spans, item = places[index], row.get("native_entity_index")
        if len(spans) > 1 and item is not None and len(places[item]) == 1 and (
                around := row_of(marked(item), places[item][0], places[item][0])):
            spans = [span for span in spans if around[0] <= span[0] and span[1] <= around[1]]
        return spans[0] if len(spans) == 1 else None

    entities = [index for index, row in enumerate(observations) if row.get("semantic_role") == "entity"
                and row.get("evidence_kind") != "source_blocker" and len(places[index]) == 1]
    home, taken = {}, {}
    for index in entities:
        page, place, same = cites[index].page, places[index][0], []
        for kept in entities:
            if kept >= index:
                break
            there, other = cites[kept].page, places[kept][0]
            if kept in home or reports[kept] == reports[index] or max(place[0], other[0]) >= min(place[1], other[1]):
                continue
            row = row_of(marked(index), place, other) or place
            if (there is page or agrees(page, there, row[1])) and same_row(marked(index), other, place):
                same.append(kept)
        if same and len({reports[kept] for kept in same}) == len(same):
            home[index] = same[0]
            taken.setdefault((same[0], reports[index]), []).append(index)
    # One report can tell two items in a row apart. Then the row alone does not say which one a citation means.
    for repeated in taken.values():
        if len(repeated) > 1:
            for index in repeated:
                del home[index]

    def at_home(index, target):
        page = cites[target].page
        if cites[index].page is page:
            return dict(observations[index])
        return _moved(observations[index], cites[index], page, observations[target]["source_id"])

    # An item moves with all of its facts, or not at all.
    facts = {}
    for index, row in enumerate(observations):
        if row.get("semantic_role") == "attribute" and row.get("native_entity_index") in home:
            facts.setdefault(row["native_entity_index"], []).append(index)
    moved = {}
    for item in list(home):
        rows = {index: at_home(index, home[item]) for index in facts.get(item, ())}
        if None in rows.values():
            del home[item]
        else:
            moved.update({index: {**row, "native_entity_index": home[item]} for index, row in rows.items()})

    result, origins, known = [], [], {}

    def add(row, index):
        role, place = row.get("semantic_role"), place_of(index, observations[index])
        if role in {"attribute", "context"} and place:
            same = known.setdefault((row["source_id"], role, place, row["value"], row.get("native_entity_index"),
                                     row.get("not_confirmed_for")), [])
            words = _label_words(row["label"])
            at = next((at for at in same if reports[origins[at]] != reports[index] and (
                words <= _label_words(result[at]["label"]) or words >= _label_words(result[at]["label"]))), None)
            if at is not None:
                if words > _label_words(result[at]["label"]):  # The label with more words says more.
                    result[at] = {**result[at], "label": row["label"]}
                if links := {*result[at].get("native_entity_indices", ()), *row.get("native_entity_indices", ())}:
                    result[at] = {**result[at], "native_entity_indices": sorted(links)}
                return
            same.append(len(result))
        result.append(row)
        origins.append(index)

    for index, row in enumerate(observations):
        if index in home:
            continue
        links = row.get("native_entity_indices") or ()
        if row.get("semantic_role") == "context" and any(link in home for link in links):
            stay = [link for link in links if link not in home]
            homes = {}
            for link in links:
                if link in home:
                    homes.setdefault(observations[home[link]]["source_id"], []).append(home[link])
            for targets in homes.values():
                if copy := at_home(index, targets[0]):
                    same_page = cites[targets[0]].page is cites[index].page
                    add({**copy, "native_entity_indices": sorted({*targets, *(stay if same_page else ())})}, index)
                    stay = [] if same_page else stay
                    links = ()
            if not stay and not links:
                continue
            row = {key: value for key, value in row.items() if key != "native_entity_indices"}
            if stay:
                row["native_entity_indices"] = stay
        add(moved.get(index, row), index)

    # An id is the position of its row, for every reader of this result.
    at = {row["native_observation_index"]: position for position, row in enumerate(result) if row.get("semantic_role") == "entity"}
    for position, row in enumerate(result):
        row = result[position] = {**row, "native_observation_index": position}
        if row.get("native_entity_index") is not None:
            row["native_entity_index"] = at.get(row["native_entity_index"])
        if row.get("native_entity_indices"):
            row["native_entity_indices"] = sorted({at[link] for link in row["native_entity_indices"] if link in at})
    return result, {index: at[home.get(index, index)] for index, row in enumerate(observations) if row.get("semantic_role") == "entity"}
