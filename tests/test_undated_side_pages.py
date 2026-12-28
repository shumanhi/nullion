"""For a question about a set day, one site's pages about other things get two places, not all of them."""
import types

from nullion.agent_turn.discovery import _few_undated_per_site

DAY = {"start": "2026-12-26", "end": "2026-12-26", "match": "schedule"}


def _row(number, url, title, **more):
    return {"url": url, "title": title, "invocation_id": "read", "json_pointer": f"/documents/0/links/{number}/url", **more}


def _kept(rows, windows=(DAY,), documents=(), listed=()):
    receipt = types.SimpleNamespace(invocation_id="read", output={"documents": list(documents)})
    links = {row["url"]: row["title"] for row in rows}
    return list(_few_undated_per_site(links, rows, [{"date_window": window} for window in windows] or [{}], [receipt],
                                      frozenset(listed)))


GUIDE = [_row(n, f"https://guide.example/page-{n}", title) for n, title in enumerate(
    ("Best restaurants", "Museums", "New year dinner", "Things to do", "Food hall"))]


def test_a_site_s_other_pages_get_two_places():
    other = _row(9, "https://hall.example/calendar", "Calendar")
    assert _kept([*GUIDE, other]) == [GUIDE[0]["url"], GUIDE[1]["url"], other["url"]]


def test_pages_that_show_the_day_or_name_an_item_keep_their_places():
    day = _row(7, "https://guide.example/events/2026/12/26/late-show", "Late show")
    item = _row(8, "https://guide.example/jazz-night", "Tickets", record_title="Jazz night")
    assert _kept([*GUIDE, day, item])[2:] == [day["url"], item["url"]]


def test_a_question_without_a_set_day_keeps_every_link():
    assert len(_kept(GUIDE, windows=())) == 5
    assert len(_kept(GUIDE, windows=({**DAY, "match": "opening_hours"},))) == 5


def test_items_that_a_page_lists_by_name_keep_their_places():
    assert len(_kept(GUIDE, listed=[(row["invocation_id"], row["json_pointer"]) for row in GUIDE])) == 5
