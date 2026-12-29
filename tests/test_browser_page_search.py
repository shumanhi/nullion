"""One search covers every page of a visit, and says on which page each line stands."""
import pytest
from hypothesis import given, settings, strategies as st

from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
from nullion.plugins.browser_plugin.browser_use_adapter import PageEvidence
from nullion.plugins.browser_plugin.page_search import OTHER_PAGE_CHARACTERS, OTHER_PAGES, search_visit


def page(number, *lines, **more):
    return {"source_id": number, "url": f"https://example.test/{number}", "title": f"Seite {number}",
            "text_lines": list(lines), "visible_text": "\n".join(lines), "controls": [], **more}


def elsewhere(found):
    return {part["source_id"]: [line["text"] for line in part["text_lines"]] for part in found.get("on_other_pages", ())}


def test_a_search_shows_what_the_other_pages_of_the_visit_have():
    pages = [page(0, "Hinflug", "Freitag 19:30"), page(1, "Rückflug", "Mittwoch 08:55"), page(2, "Preis", "322 €")]
    found = search_visit(pages, 2, 0, 0, ["322", "19:30", "Mittwoch"])
    assert [line["text"] for line in found["text_lines"]] == ["Preis", "322 €"]
    assert elsewhere(found) == {1: ["Mittwoch 08:55"], 0: ["Freitag 19:30"]}
    assert "closest_lines" not in found


def test_a_line_is_shown_once_and_an_unchanged_page_counts_once():
    same = "Sortiert nach Preis"
    pages = [page(0, same, "alt"), page(1, same, "neu"), page(2, same, "neu")]
    assert "on_other_pages" not in search_visit(pages, 2, 0, 0, [same])
    assert elsewhere(search_visit(pages, 2, 0, 0, ["neu", "alt"])) == {0: ["alt"]}


def test_words_that_stand_nowhere_get_the_closest_lines():
    pages = [page(0, "Kamin im Wohnzimmer", "Garten"), page(1, "Preis für zwei Nächte", "Küche")]
    found = search_visit(pages, 1, 0, 0, ["Wohnzimmer mit Kamin", "Küche", "xyz"])
    row, = found["closest_lines"]
    assert row["query"] == "Wohnzimmer mit Kamin"
    assert row["lines"][0] == {"source_id": 0, "index": 0, "text": "Kamin im Wohnzimmer"}


def test_text_from_a_page_is_never_a_query_operator():
    pages = [page(0, 'body:[* TO *] AND ("', "Kamin")]
    assert search_visit(pages, 0, 0, 0, ['Kamin AND body:"']) ["closest_lines"][0]["lines"]


@settings(deadline=None, max_examples=40)
@given(st.lists(st.lists(st.text("abc 日本", min_size=1, max_size=900), min_size=1, max_size=5), min_size=1, max_size=7),
       st.lists(st.text("abc日", min_size=1, max_size=3), min_size=1, max_size=4), st.data())
def test_other_pages_stay_small_and_every_line_is_the_pages_own(texts, queries, data):
    pages = [page(number, *lines) for number, lines in enumerate(texts)]
    at = data.draw(st.integers(0, len(pages) - 1))
    found = search_visit(pages, at, 0, 0, queries)
    others = found.get("on_other_pages", [])
    assert len(others) <= OTHER_PAGES and at not in [part["source_id"] for part in others]
    rows = [(part["source_id"], line) for part in others for line in part["text_lines"]]
    rows += [(line["source_id"], line) for row in found.get("closest_lines", ()) for line in row["lines"]]
    assert sum(len(line["text"]) for _, line in rows) <= OTHER_PAGE_CHARACTERS
    for number, line in rows:
        own = pages[number]["text_lines"][line["index"]]
        assert line["text"] in own if line.get("truncated") else line["text"] == own
    # No word gets lost: it is shown, or its page is named, or it stands nowhere.
    texts_shown = [line["text"] for _, line in rows] + [line["text"] for line in found["text_lines"]]
    for row in found["query_matches"]:
        stands = any(row["query"].casefold() in line.casefold() for one in pages for line in one["text_lines"])
        assert not stands or row["total_line_matches"] or row["query"] in found.get("also_on", {}) or any(
            row["query"].casefold() in " ".join(text.split()).casefold() or row["query"].casefold() in text.casefold() for text in texts_shown)


def test_a_word_on_a_page_without_room_is_named_with_its_page():
    pages = [page(0, "eins"), page(1, "zwei"), page(2, "drei"), page(3, "vier"), page(4, "fünf " + "x" * 3000), page(5, "leer")]
    found = search_visit(pages, 5, 0, 0, ["eins", "zwei", "drei", "vier", "fünf"])
    assert elsewhere(found) == {3: ["vier"], 2: ["drei"], 1: ["zwei"]}
    assert found["also_on"] == {"eins": [0], "fünf": [4]} and "closest_lines" not in found


def test_pages_without_room_are_named_even_if_another_page_shows_the_word():
    pages = [page(number, f"Kiln {number}") for number in range(6)] + [page(6, "leer")]
    found = search_visit(pages, 6, 0, 0, ["kiln"])
    assert elsewhere(found) == {number: [f"Kiln {number}"] for number in (5, 4, 3)}
    assert found["also_on"] == {"kiln": [2, 1, 0]}


def test_a_long_closest_line_is_cut_around_its_words():
    pages = [page(0, "x " * 2000 + "Kamin im Haus " + "y " * 2000)]
    line, = search_visit(pages, 0, 0, 0, ["Haus mit Kamin"])["closest_lines"][0]["lines"]
    assert line["truncated"] and "Kamin" in line["text"] and len(line["text"]) <= 300


def test_a_line_from_before_a_later_choice_says_so():
    pages = [page(0, "180 €", choices_made=0), page(1, "ausgebucht", choices_made=1), page(2, "Bild €", choices_made=1)]
    parts = search_visit(pages, 1, 0, 0, ["€"])["on_other_pages"]
    assert [(part["source_id"], "before_a_later_choice" in part) for part in parts] == [(2, False), (0, True)]


@pytest.mark.parametrize("told", [False, True])
def test_a_line_shown_from_another_page_counts_as_read(told):
    evidence = PageEvidence("fixture", BrowserPolicy())
    evidence.pages = [page(0, "Freitag 19:30"), page(1, "Preis", "322 €")]
    evidence.note_shown(evidence.page_state())
    view = evidence.page_state(queries=["322", "19:30"])
    if told:
        evidence.note_shown(view)
    assert evidence.adds_nothing(view) is told
