"""A task that asks for several results is not answered by the first candidate."""
import asyncio
from types import SimpleNamespace

import pytest

from nullion.captured_rows import CARD, LIST_ROW
from nullion.plugins.browser_plugin.browser_repeats import applies_to_list, page_navigation, turned_the_page
from nullion.plugins.browser_plugin.adaptive_browser import MAX_MORE_RESULTS, _earlier_pages, _is_same_search, _more_results, _open_page_first, _page_before
from nullion.plugins.browser_plugin.browser_use_adapter import BrowserReport, PageEvidence
from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy


def report(missing=0, status="answered", **fields):
    return BrowserReport(goal_status=status, next_action="report", results_missing=missing, **fields)


def test_a_candidate_without_a_result_sends_the_worker_on():
    more = _more_results(report(2), 0, 3)
    assert more["results_missing"] == 2 and more["next"]


@pytest.mark.parametrize("status", ["answered", "partial"])
def test_the_search_goes_on_only_within_its_limit_and_while_facts_arrive(status):
    assert _more_results(report(1, status), MAX_MORE_RESULTS - 1, 1)
    assert _more_results(report(1, status), MAX_MORE_RESULTS, 1) is None
    assert _more_results(report(1, status), 0, 0) is None


def test_a_complete_or_blocked_report_ends_as_before():
    assert _more_results(report(), 0, 3) is None
    assert _more_results(report(2, "blocked", blocker="403"), 0, 1) is None


def test_a_report_without_the_count_stays_valid():
    kept = BrowserReport.read({"goal_status": "answered", "next_action": "report", "results_missing": "unsure"})
    assert kept.results_missing == 0


LIST, ONE, TWO = "https://example.org/list?day=1", "https://example.org/a", "https://example.org/b"
PLACE = {"label": "店", "semantic_role": "entity", "value": "x", "quote": "x"}


@pytest.mark.parametrize("visited,entities,expected", [
    ([LIST, ONE], 1, LIST),
    ([LIST, ONE, ONE + "#times"], 1, LIST),
    ([LIST, ONE, LIST, TWO], 0, LIST),
    ([LIST, ONE], 2, None),
    ([LIST, ONE + "?seats=2", ONE + "?seats=2&date=5"], 1, LIST),
    (["https://example.org/s?q=x", "https://example.org/s?q=x&id=7"], 1, "https://example.org/s?q=x"),
    ([ONE], 1, None),
    (["https://other.test/list", ONE], 1, None),
])
def test_the_way_back_is_the_page_that_led_to_a_single_candidate(visited, entities, expected):
    assert _page_before([{"url": url} for url in visited], report(1, observations=[PLACE] * entities)) == expected


def test_one_reported_row_of_a_list_does_not_lead_away_from_that_list():
    pages = [{"url": LIST}, {"url": LIST + "&kind=7"}]
    assert _page_before(pages, report(1, observations=[PLACE]), in_list=True) is None
    evidence = PageEvidence("web:test", BrowserPolicy())
    row = {"visible_text": "Liste\nLaden 5 70 €\nLaden 6 80 €", "url": LIST, "marks": [(6, 18, 1, LIST_ROW), (19, 31, 1, LIST_ROW)]}
    evidence.pages, evidence.observations = [row], [{"semantic_role": "entity", "value": "Laden 5"}]
    evidence._item_places = {0: SimpleNamespace(page=row, control_place=None, spans=[(6, 13)])}
    assert evidence.reported_from_a_list()
    evidence._item_places = {0: SimpleNamespace(page=row, control_place=None, spans=[(0, 5)])}
    assert not evidence.reported_from_a_list()
    evidence.pages = [row, {**row}]  # The page that is open now is another one.
    assert not evidence.reported_from_a_list()


@pytest.mark.parametrize("name,role,stays", [("Laden 5", "entity", True), ("19:30", "attribute", False), ("Laden 6", "entity", False)])
def test_an_items_own_page_is_not_a_list_of_results(name, role, stays):
    """A free time in a list, or the page's own name in the path at the top, does not make it one."""
    page = {"visible_text": "Laden 6\nStart\nLaden 6\n19:30\nLaden 5", "url": LIST, "subject": ((0, 7), (0, 7)),
            "marks": [(14, 21, 1, LIST_ROW), (22, 27, 1, LIST_ROW), (28, 35, 1, LIST_ROW)]}
    evidence = PageEvidence("web:test", BrowserPolicy())
    at = page["visible_text"].rindex(name)
    evidence.pages, evidence.observations = [page], [{"semantic_role": role, "value": name}]
    page["marks"] = [(at, at + len(name) + 1, 1, LIST_ROW)]
    evidence._item_places = {0: SimpleNamespace(page=page, control_place=None, spans=[(at, at + len(name))])}
    assert evidence.reported_from_a_list() is stays


def _listing(names, number, *, bare=True, before=""):
    text = before + "\n".join(f"{name}\n19:00" for name in names) + "\n1\n2\n3"
    rows, at = [], len(before)
    for name in names:
        rows.append((at, at + len(name) + 6, 1, LIST_ROW)); at += len(name) + 7
    return {"visible_text": text, "url": LIST, "marks": rows, "pager": [{"at": at, "end": len(text), "number": number, "more": True, "next": f"n{number + 1}",
            "controls": ["n1", "n2", "n3"], "numbered": [[1, "n1"], [2, "n2"], [3, "n3"]], **({"bare": True} if bare else {})}]}


def test_numbers_outside_a_navigation_element_turn_the_page_only_if_other_items_follow():
    first = _listing(["Uhu", "Eule", "Kauz"], 1)
    assert page_navigation(first, first["pager"]) == first["pager"]
    above = {**first["pager"][0], "at": 0, "end": 5}
    assert page_navigation(first, [above]) == [] and page_navigation({**first, "marks": []}, first["pager"]) == []
    assert page_navigation(first, [above, *first["pager"]]) == first["pager"]
    assert page_navigation(first, [*first["pager"], {**first["pager"][0], "number": 2}]) == []
    assert turned_the_page(first, _listing(["Falke", "Adler", "Uhu", "Milan", "Sperber"], 2))
    assert not turned_the_page(first, _listing(["Uhu", "Eule", "Kauz"], 2))  # Other prices for more guests.
    assert not turned_the_page(first, _listing(["Falke", "Adler", "Milan"], 1))

    evidence = PageEvidence("web:test", BrowserPolicy())
    for page, start in ((first, 0), (_listing(["Uhu", "Eule", "Kauz"], 1, bare=False), None)):
        evidence.pages, evidence._list_from = [page], 0
        evidence.note_action("n2", "click")
        assert (evidence._list_from, evidence._maybe_turned) == ((1, (page, 0)) if start is not None else (0, None))


@pytest.mark.parametrize("missing,status,said", [(0, "completed", False), (1, "partial", True), (2, "partial", True)])
def test_a_task_that_ends_short_says_what_is_missing(missing, status, said):
    evidence = PageEvidence("web:test", BrowserPolicy())
    asyncio.run(evidence.capture(SimpleNamespace(url=ONE, title="店", screenshot="",
                                                 dom_state=SimpleNamespace(llm_representation=lambda: "寿司 A\n19:30")), step=1))
    fact = {"label": "時刻", "value": "19:30", "quote": "寿司 A\n19:30", "source_url": ONE}
    assert evidence.retain(report(missing, observations=[fact])) == 1
    result = evidence.result(error=None, elapsed=1, steps=2, done=True)
    assert result["report_status"] == status
    assert any(f"{missing} more result" in line for line in result["unknowns"]) is said


def test_a_page_that_was_opened_and_never_reported_is_offered_again():
    evidence = PageEvidence("web:test", BrowserPolicy())
    urls = [LIST, ONE, "https://other.test/a", TWO, TWO]
    evidence.pages = [{"source_id": index, "url": url, "title": f"店 {index}", "text_lines": [f"{url} {n}" for n in range(4)]}
                      for index, url in enumerate(urls)]
    evidence.observations = [{"source_id": 4, "value": "寿司 B"}]
    left = evidence.pages_without_a_report()
    assert [row["source_id"] for row in left] == [1] and left[0]["title"] == "店 1" and left[0]["shows"].startswith(ONE)
    assert _more_results(report(1), 0, 1, left)["seen_but_not_reported"]["pages"] == left
    assert "seen_but_not_reported" not in _more_results(report(1), 0, 1)
    assert "results_missing" in BrowserReport.model_json_schema()["required"]


def test_a_table_that_opened_on_the_same_page_is_offered_too():
    """A library's catalogue shows its branches in a table or a panel. The address stays the same."""
    evidence = PageEvidence("web:test", BrowserPolicy())
    top = ["ジェイムズ", "本", "貸出可", "58丁目"]
    table = [f"支店 {n} 貸出可" for n in range(9)]
    views = [["検索"], top, top + table[:5], top + table, top + ["1 件", "2 件"], top + ["大活字本", "支店 X", "支店 Y"]]
    evidence.pages = [{"source_id": index, "url": ONE, "title": "目録", "text_lines": lines} for index, lines in enumerate(views)]
    evidence.observations = [{"source_id": 1, "value": "ジェイムズ"}]
    evidence.note_shown({"source_id": 1, "text_lines": []})
    # The newest first. The shorter table is part of the later one, and a counter alone is nothing to go back for.
    assert [row["source_id"] for row in evidence.pages_without_a_report()] == [5, 3]
    evidence.note_shown({"source_id": 5, "text_lines": []})
    assert [row["source_id"] for row in evidence.pages_without_a_report()] == [3]


@pytest.mark.parametrize("then,now,url,offered", [
    ({"tag": "INPUT", "label": "日付", "value": "1/7"}, {"value": "1/8"}, ONE, []),
    ({"tag": "BUTTON", "id": "date", "text": "1月7日"}, {"text": "1月8日"}, ONE, []),
    ({"tag": "INPUT", "name": "nonstop", "checked": False}, {"checked": True}, ONE, []),
    ({"tag": "LI", "label": "1月7日", "selected": "true"}, {"selected": "false"}, ONE, []),
    # A date button that has no name of its own says the date in its text or label.
    ({"tag": "BUTTON", "text": "1月7日"}, {"text": "1月8日"}, ONE, []), ({"tag": "BUTTON", "label": "Jan 7"}, {"label": "Jan 8"}, ONE, []),
    # The weekday or month changes with it. The page says that such a button opens something.
    ({"tag": "BUTTON", "text": "Do., 7. Januar", "expanded": "false"}, {"text": "Fr., 8. Januar"}, ONE, []),
    ({"tag": "BUTTON", "label": "31. Januar", "opens": True}, {"label": "1. Februar"}, ONE, []),
    ({"tag": "BUTTON", "text": "支店 3 件", "opens": True}, {}, ONE, [0]),
    ({"tag": "INPUT", "label": "日付", "value": "1/7"}, {}, ONE + "?date=0107", []),
    # Opening a table changes no setting.
    ({"tag": "BUTTON", "id": "more", "text": "所蔵一覧", "expanded": "true"}, {"text": "閉じる", "expanded": "false"}, ONE, [0]),
])
def test_a_view_from_before_another_date_or_filter_is_not_offered(then, now, url, offered):
    """On one address, nothing tells the price of the old date from the one that is missing."""
    evidence = PageEvidence("web:test", BrowserPolicy())
    evidence.pages = [{"source_id": index, "url": address, "title": "料金", "text_lines": lines, "controls": [row]} for index, (address, lines, row) in enumerate((
        (LIST, ["探す"], {}), (url, ["1月7日", "120 円", "空席 4", "窓側"], then), (ONE + ("?date=0108" if url != ONE else ""), ["1月8日", "満席"], {**then, **now})))]
    evidence.note_shown({"source_id": 2, "text_lines": []})
    assert [row["source_id"] - 1 for row in evidence.pages_without_a_report()] == offered


def test_one_of_two_date_buttons_can_change():
    evidence = PageEvidence("web:test", BrowserPolicy())
    dates = lambda *rows: [{"tag": "BUTTON", "text": row, "expanded": "false"} for row in rows]  # noqa: E731
    evidence.pages = [{"source_id": index, "url": ONE, "title": "便", "text_lines": lines, "controls": controls} for index, (lines, controls) in enumerate((
        (["探す"], []), (["120 円", "空席 4", "窓側"], dates("7. Januar", "9. Januar")), (["満席"], dates("7. Januar", "12. Januar"))))]
    evidence.note_shown({"source_id": 2, "text_lines": []})
    assert evidence.pages_without_a_report() == []
    evidence.pages[2]["controls"] = dates("7. Januar", "9. Januar", "3 Filter")
    assert [row["source_id"] for row in evidence.pages_without_a_report()] == [1]


def test_free_times_that_differ_are_no_other_setting():
    evidence = PageEvidence("web:test", BrowserPolicy())
    times = lambda *rows: [{"tag": "BUTTON", "text": row} for row in rows]  # noqa: E731
    evidence.pages = [{"source_id": index, "url": ONE, "title": "席", "text_lines": lines, "controls": controls} for index, (lines, controls) in enumerate((
        (["探す"], []), (["18:00", "18:15", "19:30", "窓側"], times("18:00", "18:15", "19:30")), (["20:00", "21:00"], times("20:00", "21:00"))))]
    evidence.note_shown({"source_id": 2, "text_lines": []})
    assert [row["source_id"] for row in evidence.pages_without_a_report()] == [1]


@pytest.mark.parametrize("url,safe", [
    ("https://shop.test/list?sort=price&page=2", True), ("https://shop.test/blog/how-to-pay-rent", True),
    ("https://shop.test/cart/add?id=7", False), ("https://shop.test/orders/7/cancelOrder", False),
    ("https://shop.test/item?buyNow=1", False), ("https://shop.test/logout", False), ("https://shop.test/x?action=add_to_cart&id=7", False),
    ("https://shop.test/flights?depart=2027-01-15&return=2027-01-20", True), ("https://shop.test/%6Cogout", False), ("https://shop.test/checkout/step-2", False)])
def test_an_address_that_can_do_something_is_not_opened_again(url, safe):
    pages = [{"url": url}, {"url": "https://shop.test/item/9"}]
    assert _earlier_pages(pages) == ([0] if safe else [])
    assert _page_before(pages, report(1, observations=[PLACE])) == (url if safe else None)


@pytest.mark.parametrize("earlier,url,same", [
    ("/list?sort=a", "/list?sort=b", True), ("/fly/search?route=1&hl=en&step=2", "/fly/search/list?route=1&hl=en", True),
    # Something new in the address, another place on the site, or a last step can belong to a booking.
    ("/fly/search?route=1", "/fly/search/list?route=1&token=x", False), ("/fly/search?route=1", "/done?route=1", False),
    ("/?route=1", "/done?route=1", False), ("/book?slot=3", "/book/confirm?slot=3", False), ("/book?slot=3", "/book/payment?slot=3", False),
    ("/fly/search", "/fly/search/list", False), ("/booking?slot=3", "/app#/payment", False),
    # A last step is never opened again, also at an address that differs only in its values.
    ("/checkout?step=1", "/checkout?step=2", False), ("/pay?token=1", "/pay?token=2", False), ("/booking?step=1", "/booking?step=confirm", False),
    ("/booking/search?date=2027-01-08", "/booking/search?date=2027-01-09", True),
    # Opening the page a site shows after its form asks for it once more. It presses nothing, and only an error page is opened again.
    ("/booking?slot=3", "/booking/success?slot=3", True)])
def test_results_below_the_address_of_their_form_are_the_same_search(earlier, url, same):
    assert _is_same_search([{"url": "https://air.test" + earlier}], "https://air.test" + url) is same


def test_the_page_that_is_open_now_is_reported_before_an_earlier_one():
    evidence = PageEvidence("web:test", BrowserPolicy())
    evidence.pages = [{"source_id": index, "url": url, "title": "", "text_lines": [f"{index} {n}" for n in range(4)]}
                      for index, url in enumerate((LIST, ONE, TWO))]
    # The model went back to page 1 to compare, and page 2 is open.
    evidence._view = {1: ()}
    assert _open_page_first(evidence, 1) == 2
    assert _open_page_first(evidence, 2) is None
    # Something from it was reported, or an earlier page is the only one left out.
    evidence.observations = [{"source_id": 2, "value": "x"}]
    assert _open_page_first(evidence, 1) is None


def _stays(on, *names, above=""):
    """A list page with one filter above it, as the capture gives it."""
    text = above + "Fireplace\n" + "\n".join(f"{name}\n$10" for name in names)
    at = text.index("Fireplace")
    marks = [(text.index(name), text.index(name) + len(name) + 4, 1, LIST_ROW) for name in names]
    if above:
        marks.append((0, at + 9, 2, CARD))
    return {"visible_text": text, "marks": marks, "control_places": [(at, at + 9)],
            "controls": [{"tag": "BUTTON", "role": "checkbox", "id": "f", "label": "Fireplace", "checked": on}]}


def _applies(*pages, source_id=None, names=("Mill", "Barn")):
    at = len(pages) - 1 if source_id is None else source_id
    start = pages[-1]["visible_text"].index(names[0])
    return applies_to_list(list(pages), at, 0, [(len(pages) - 1, start)] * len(names))


def test_a_filter_applies_to_the_results_only_when_the_page_proves_it():
    on, off = _stays(True, "Mill", "Barn"), _stays(False, "Mill", "Loft", "Barn")
    assert _applies(off, on)
    # It was on from the start, such as from the address.
    assert _applies(on)
    assert not _applies(off)
    # Ticked in a panel and not applied yet: the rows are still the same.
    assert not _applies(_stays(False, "Mill", "Barn"), on)
    # A choice in a card with more text is about that card, such as a saved home above the list.
    assert not _applies(_stays(True, "Mill", "Barn", above="Saved home\n$7\n"))
    # The items were read while it was off.
    assert not _applies(on, off, source_id=0, names=("Mill", "Loft", "Barn"))
    # A typed text can still wait for its search.
    typed = _stays(None, "Mill", "Barn")
    typed["controls"][0].update(tag="INPUT", value="x", checked=None)
    assert not _applies(typed)
    # Nothing says which of two alike controls it is.
    twice = _stays(True, "Mill", "Barn")
    twice["controls"] *= 2
    assert not _applies(twice)
    # A second list below can hold homes that do not have a fireplace.
    text = "Fireplace\nMill\nHudson\n$10\nBarn\nHudson\n$10\nLoft\n$10\nTent\n$10"
    lists = {**on, "visible_text": text, "marks": [
        (text.index(name), text.index(name) + size, group, LIST_ROW) for name, size, group in (("Mill", 15, 1), ("Barn", 15, 1), ("Loft", 8, 3), ("Tent", 8, 3))]}
    assert _applies(lists) and not _applies(lists, names=("Loft", "Tent"))


def _with_more(page, **states):
    """The page with other controls below the list, such as ``pool=True`` for a box or ``sort="price"`` for a menu."""
    more = [{"tag": "SELECT", "id": name, "value": state} if isinstance(state, str) else
            {"tag": "BUTTON", "role": "checkbox", "id": name, "label": name, "checked": state} for name, state in states.items()]
    return {**page, "controls": page["controls"] + more, "control_places": [*page["control_places"], *[None] * len(more)]}


def test_a_filter_counts_only_when_it_is_what_changed_the_rows():
    before, same, after = _stays(False, "Mill", "Loft", "Barn"), _stays(True, "Mill", "Loft", "Barn"), _stays(True, "Mill", "Barn")
    # The order changed the rows, and the box may still wait for its button.
    assert not _applies(_with_more(before, sort="name"), _with_more(after, sort="price"))
    assert not _applies(_with_more(before, sort="name"), _with_more(same, sort="name"), _with_more(after, sort="price"))
    # It changed nothing when it was ticked, and then another box did.
    assert not _applies(_with_more(before, pool=False), _with_more(same, pool=False), _with_more(after, pool=True))
    # Two boxes, applied together from a panel or one after the other.
    assert _applies(_with_more(before, pool=False), _with_more(same, pool=True), _with_more(after, pool=True))
    assert _applies(_with_more(before, pool=False), _with_more(after, pool=False), _with_more(_stays(True, "Barn", "Tent"), pool=True), names=("Barn", "Tent"))
    assert _applies(_with_more(before, pool=False), _with_more(after, pool=True))
    # The end of a price slider follows the results.
    slider = [{"tag": "INPUT", "role": "slider", "id": "max", "value": value} for value in ("2100", "2000")]
    moved = [{**view, "controls": [*view["controls"], end], "control_places": [*view["control_places"], None]} for view, end in zip((before, after), slider)]
    assert _applies(*moved)
    # It first appears switched on, over the same rows as before and then over others.
    hidden = {**before, "controls": [], "control_places": []}
    assert not _applies(hidden, same, names=("Mill", "Loft", "Barn"))
    assert _applies(hidden, after)
    # The rows changed while it was off, and not since.
    assert not _applies(before, _stays(False, "Mill", "Barn"), after)


def test_a_page_whose_rows_cannot_be_read_keeps_the_rest_of_the_capture():
    import asyncio

    text = "Mill\n$10\nNext"

    async def read():
        return {"url": "https://homes.example/", "text": text, "controls": [{"tag": "BUTTON", "label": "Next"}],
                "text_places": {"failed": True, "controls": [[9, 13]], "pager": [{"at": None, "end": None}]}}

    evidence = PageEvidence("operator", BrowserPolicy(), text_capture=read)
    asyncio.run(evidence.capture(SimpleNamespace(url="https://homes.example/", title="Homes", dom_state=None, screenshot=None)))
    page = evidence.pages[-1]
    assert page["visible_text"] == text and page["control_places"] == [(9, 13)] and page["pager"]


def test_a_failure_the_site_has_shown_before_is_known_again():
    evidence = PageEvidence("web:test", BrowserPolicy())

    def page(url, *lines):
        evidence.pages.append({"source_id": len(evidence.pages), "url": url, "title": "", "text_lines": list(lines), "visible_text": "\n".join(lines)})

    page(ONE, "Suche", "Economy")
    page(ONE + "?n=1", "Suche", "Economy (alle)", "Keine Treffer", "Etwas ging schief.", "Neu laden")
    failed = report(status="blocked", source_failed="site_error", observations=[
        {"label": "Fehler", "text_selection": {"source_id": 1, "start_line": 2, "end_line": 3}},
        {"label": "Klasse", "text_selection": {"source_id": 1, "start_line": 0, "end_line": 0}}])
    cited = evidence.failure_shown(failed)
    assert cited and not evidence.shows_known_failure()
    page(ONE + "?n=1", "Suche", "Economy (alle)", "Zug 1", "9 €")
    evidence.note_failure(cited)
    assert not evidence.shows_known_failure()  # What stands on every page is no failure.
    page(ONE + "?n=2", "Suche", "Nonstop", "Keine Treffer", "Etwas ging schief.", "Neu laden")
    assert evidence.shows_known_failure()
    page(ONE + "?n=3", "Suche", "Nonstop", "Keine Treffer")
    assert not evidence.shows_known_failure()  # An empty list is no failure of the site.


@pytest.mark.parametrize("links,address", [
    ([["Hotel Aurora\nÖffnet ein neues Fenster", "https://h.test/aurora?d=1#a"], ["Hotel Aurora", "https://h.test/aurora?d=1#b"]], "https://h.test/aurora?d=1"),
    ([["Hotel Aurora", "https://h.test/aurora"], ["Hotel Aurora", "https://h.test/aurora-2"]], None),  # Two addresses go by this name.
    ([["Hotel Aurora Süd", "https://h.test/sued"]], None), ([["Ansehen", "https://h.test/aurora"]], None),
    ([["Hotel Aurora", "https://h.test/aurora?session=geheim"]], None), ([], None),
    ([["Hotel Aurora", "https://h.test/app#/hotel/1"], ["Hotel Birke", "https://h.test/app#/hotel/2"]], "https://h.test/app#/hotel/1"),
    # Below the list the page shows the hotel once more, with an address of its own.
    ([["Hotel Aurora", "https://h.test/aurora?at=1", (0, 12)], ["Hotel Aurora", "https://h.test/aurora?at=ad", (40, 52)]], "https://h.test/aurora?at=1"),
    ([["Hotel Aurora", "https://h.test/app#a"], ["Hotel Birke", "https://h.test/app#b"]], None),  # One page for both is nobody's own.
    ([["Hotel Aurora", ONE + "#a"]], None), ([["Hotel Aurora", "https://h.test/cart?add-to-cart=5"]], None)])
def test_an_item_gets_the_link_that_shows_its_name(links, address):
    evidence = PageEvidence("web:test", BrowserPolicy())
    lines = ["Hotel Aurora", "217 €", "Hotel Birke"]
    evidence.pages = [{"source_id": 0, "url": ONE, "title": "", "text_lines": lines, "visible_text": "\n".join(lines), "text": "", "path": None,
                       "captured_at": 1.0, "controls": [], "addresses": [(*link, None)[:3] for link in links]}]
    evidence.retain(report(observations=[
        {"label": "Hotel", "semantic_role": "entity", "text_selection": {"source_id": 0, "start_line": 0, "end_line": 0}},
        {"label": "Hotel", "semantic_role": "entity", "text_selection": {"source_id": 0, "start_line": 2, "end_line": 2}}]))
    assert evidence.observations[0].get("own_url") == address


@pytest.mark.parametrize("cited,sure", [("aurora", True), ("aurora#fotos", True), ("gastgeber", False), ("birke", False)])
def test_a_cited_address_is_sure_if_the_page_gives_it_to_the_item(cited, sure):
    """The link over a card says "詳細を見る: Hotel Aurora", so no line of it is the name alone."""
    evidence = PageEvidence("web:test", BrowserPolicy())
    lines = ["Hotel Aurora", "217 €", "Hotel Birke", "190 €"]
    text = "\n".join(lines)
    addresses = [("詳細を見る: " + name, f"https://h.test/{path}", (at := text.index(name), at + len(name)))
                 for name, path in (("Hotel Aurora", "aurora"), ("Hotel Birke", "birke"))]
    evidence.pages = [{"source_id": 0, "url": ONE, "title": "", "text_lines": lines, "visible_text": text, "text": "", "path": None,
                       "captured_at": 1.0, "controls": [], "addresses": addresses, "marks": [(0, 18, 1, LIST_ROW), (19, len(text), 1, LIST_ROW)],
                       "attributes": [{"attribute": "href", "value": f"https://h.test/{cited}", "of": "詳細を見る"}]}]
    evidence.retain(report(observations=[
        {"label": "Hotel", "semantic_role": "entity", "text_selection": {"source_id": 0, "start_line": 0, "end_line": 0}},
        {"label": "Adresse", "semantic_role": "attribute", "entity_index": 0, "source_id": 0, "attribute_index": 0}]))
    assert ("not_confirmed_for" not in evidence.observations[1]) is sure, evidence.observations
