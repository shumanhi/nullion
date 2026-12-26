"""Every site the user named gets a share, new things show their own date, and a wanted link needs no planned site."""
from datetime import date
from types import SimpleNamespace

import pytest
from hypothesis import given, settings, strategies as st

from nullion.agent_turn.discovery import _best_listed_first, _name_lists, _named_sources_in_turn
from nullion.evidence_alignment import named_sources_of
from nullion.research_evidence_nodes import dated_name_records, listed_name_records
from nullion.research_item_review import _FieldReview, _VerifiedResearchItem, with_older_date
from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items
from nullion.research_ranking import rank_list_records
from nullion.tools import ToolResult


@pytest.fixture(autouse=True)
def numeric_dates(monkeypatch):
    """A date in words depends on today. These tests are about what stands beside it."""
    from nullion import preferences
    monkeypatch.setattr(preferences, "format_readable_date", lambda day, date_format, *, today: day.isoformat())

TODAY = date(2026, 12, 25)
SHOPS = [{"name": "Lumora", "quote": "lumora"}, {"name": "Casa Verde", "quote": "casa verde"}]


def page(url, blocks, *, title="", before=(), after=()):
    """A page of text blocks. A block is its lines, with a link over the lines in ``linked``."""
    lines, links = list(before), []
    for number, (words, linked) in enumerate(blocks):
        lines += words
        if linked:
            links.append({"url": f"{url}item/{number}", "text": "\n".join(linked)})
    return {"url": url, "document_title": title, "text": "\n".join([*lines, *after]), "links": links,
            "atomic_text_capture": True}


def cards(url, items, *, title=""):
    """A page whose cards the browser captured as records."""
    lines, links, records = ["Menu"], [], []
    for number, (name, label) in enumerate(items):
        detail = f"{name}\n{label}" if label else name
        links.append({"url": f"{url}p/{number if name != label else 0}-{number}", "text": name, "listing_content_link": True})
        records.append({"title": name, "detail": detail, "listing_link_indices": [number]})
        lines.append(detail)
    return {"url": url, "document_title": title, "text": "\n".join(lines), "links": links, "section_records": records,
            "atomic_text_capture": True}


def shown(document, records):
    return [document["text"][start:end] for start, end, *_ in records]


def capture(document):
    return SimpleNamespace(key=("r", document["url"]), url=document["url"], document=document)


@pytest.mark.parametrize("url,titles,rows,expected", [
    ("https://www.lumora.com/x", ("Casa Verde sale",), (), ("Lumora",)),
    ("https://news.example.com/x", ("Casa Verde und Lumora",), (), ("Lumora", "Casa Verde")),
    ("https://news.example.com/x", ("Lampen",), ("Lampe von Casa Verde", "Globe, Casa Verde", "Tisch"), ("Casa Verde",)),
    ("https://news.example.com/x", ("Lampen",), ("Lampe von Casa Verde", "Globe", "Tisch"), ()),
    ("", (), (), ()),
])
def test_a_page_belongs_to_the_site_it_is_on_or_is_about(url, titles, rows, expected):
    assert named_sources_of(SHOPS, url, *titles, rows=rows) == expected


@settings(max_examples=60, deadline=None)
@given(st.integers(6, 14), st.integers(0, 3), st.sampled_from(["above", "below"]), st.booleans(), st.booleans(),
       st.sampled_from([lambda d: f"{d:%B} {d.day}", lambda d: f"{d.day} {d:%b} {d.year}", lambda d: f"{d:%b}. {d.day}, {d.year}"]))
def test_a_date_never_moves_to_the_next_item(count, extra, side, published, footer, written):
    days = [date(2026, 12, 1 + 2 * n) if n < 12 else date(2026, 11, n) for n in range(count)]
    names = [f"Konzert {chr(65 + n)}" for n in range(count)]
    blocks = []
    for day, name in zip(days, names):
        rest = [f"Text {name} {n}" for n in range(extra)]
        blocks.append(([written(day), name, *rest] if side == "above" else [name, *rest, written(day)], [name]))
    document = page("https://hall.example/", blocks,
                    before=(["Nov. 30, 2026"] + ["Einleitung"] * 60 if published else []) + ["Ein langer Satz " * 5],
                    after=["Ein langer Satz " * 5, "Kontakt"] if footer else [])
    found = dated_name_records(document, today=TODAY)
    assert len(found) == count
    for (start, end, index, when), day, name in zip(found, days, names):
        text = document["text"][start:end]
        assert when == (day.year, day.month, day.day) and written(day) in text and name in text
        assert document["links"][index]["text"] == name
        assert not any(other in text for other in names if other != name)


def test_a_list_that_could_be_read_both_ways_gives_no_dates():
    blocks = [([f"Dec. {n}, 2026", f"Abend {chr(65 + n)}"], [f"Abend {chr(65 + n)}"]) for n in range(1, 9)]
    document = page("https://hall.example/", [(["Abend Null"], ["Abend Null"]), *blocks])
    assert dated_name_records(document, today=TODAY) == ()


def test_a_card_shows_its_own_year_and_a_sentence_never_does():
    made = [([f"Film {n}", f"1h {n}m · {2019 + n}"],) * 2 for n in range(6)]
    prose = [(["Buch", "Das Jahr 2022 war lang, und davon handelt dieses ganze Buch von Anfang an."],) * 2]
    document = page("https://films.example/", [*made, *prose])
    assert [when for *_, when in dated_name_records(document, today=TODAY)] == [(2019 + n, 0, 0) for n in range(6)]
    assert dated_name_records({**document, "atomic_text_capture": False}, today=TODAY) == ()
    assert dated_name_records({"text": None}, today=TODAY) == ()


def test_names_and_labels_of_a_front_page_are_listed_without_bare_labels():
    items = [(f"Leuchte {chr(65 + n)}", "NEU" if n % 3 == 0 else "") for n in range(9)]
    items[4:4] = [("NEU", ""), ("SALE", ""), ("NEU", "")]
    document = cards("https://lumora.com/", items)
    found = shown(document, listed_name_records(document))
    assert "Leuchte A\nNEU" in found and "NEU" not in found and "SALE" not in found
    first = rank_list_records(document, listed_name_records(document), "neu leuchte")[0]
    assert document["text"][first[0]:first[1]].endswith("NEU")
    assert listed_name_records({**document, "section_records": document["section_records"][:4]}) == ()


@pytest.mark.parametrize("kind", ["shops", "news"])
def test_each_named_site_gets_its_own_part_of_the_answer_room(kind):
    big = cards("https://lumora.com/", [(f"Artikel {n} " + "x" * 60, "") for n in range(200)])
    small = cards("https://casaverde.com/", [(f"Verde {n}", "NEU") for n in range(12)])
    other = cards("https://else.example/", [(f"Anderes {n}", "") for n in range(12)])
    rows = _linked_list_rows([capture(big), capture(small), capture(other)], show_urls=False, named_sources=SHOPS)
    assert len(rows["r", small["url"]][0]) == 12
    assert len(rows["r", big["url"]][0]) > 5
    without = _linked_list_rows([capture(big), capture(small)], show_urls=False)
    assert without["r", small["url"]][0]


def test_the_newest_dated_items_come_first_and_the_future_last():
    days = ["Dec. 1, 2026", "Dec. 24, 2026", "Dec. 30, 2026", "Dec. 20, 2026", "Dec. 2, 2026", "Dec. 3, 2026"]
    document = page("https://hall.example/", [([day, f"Abend {n}"], [f"Abend {n}"]) for n, day in enumerate(days)])
    from nullion import retained_work_context as context

    class Today(date):
        @classmethod
        def today(cls):
            return TODAY

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr("datetime.date", Today)
        patch.setattr(context, "LISTED_DATES_CHARS", 330)
        newest = _linked_list_rows([capture(document)], show_urls=False, date_order="newest_first")
        soonest = _linked_list_rows([capture(document)], show_urls=False, date_order="earliest_first")
    assert [row[1].split("\n")[0] for row in newest["r", document["url"]][0]] == ["Dec. 24, 2026", "Dec. 20, 2026"]
    assert "Dec. 30, 2026" in soonest["r", document["url"]][0][-1][1] or any(
        "Dec. 30, 2026" in row[1] for row in soonest["r", document["url"]][0])


@pytest.mark.parametrize("field,order,expected", [
    ({"ordering_year": 2020}, "newest_first", "2020"), ({"ordering_year": 2025}, "newest_first", None),
    ({"value": "x", "source_day": date(2025, 11, 3)}, "newest_first", "2025-11-03"),
    ({"value": "x", "source_day": date(2026, 12, 1)}, "newest_first", None),
    ({}, "newest_first", None), ({"ordering_year": 2020}, "earliest_first", None), ({"ordering_year": 2020}, None, None)])
def test_an_item_that_is_not_new_says_so_and_stays_in_the_list(field, order, expected):
    plan = {"fields": [{"id": "day", "label": "Datum", "kind": "fact", "required": False,
                        **({"order_by_date": order} if order else {})}]}
    shown = ResearchItem("Lampe", "https://lumora.com/", (ResearchItemField("Datum", "fact", **{"value": None, **field}),), "")
    item = _VerifiedResearchItem(shown, "o", {}, _FieldReview.assess(plan, shown.fields, None), ("a", "b", ()))
    marked = with_older_date(item, plan, TODAY)
    assert marked.presentation.older_date == expected and marked.publishable
    text = render_research_items((marked.presentation,))
    assert ("**Not new, dated:** " + expected in text) if expected else "Not new" not in text


def test_a_year_inside_other_words_dates_no_card():
    made = [([f"Film {n}", "Nach dem Hit von 1999 gedreht"],) * 2 for n in range(6)]
    assert dated_name_records(page("https://films.example/", made), today=TODAY) == ()


NAMES = [f"Lampe {letter}" for letter in "ABCDEFGH"]


def dated(detail, *, before=(), after=(), card=True):
    """What a list with this detail line on each item says about dates."""
    blocks = [([name, *detail(n)], ["\n".join([name, *detail(n)])] if card else [name]) for n, name in enumerate(NAMES)]
    document = page("https://hall.example/", blocks, before=before, after=after)
    return {document["links"][index]["text"].split("\n")[0]: when for *_, index, when in dated_name_records(document, today=TODAY)}


@pytest.mark.parametrize("line", ["$1999", "1999 €", "Passt zu 2019 Corolla Modellen", "3y ago", "2 days ago", "Sat 5", "Kapitel 12"])
def test_a_price_an_age_or_a_number_is_no_date(line):
    assert not dated(lambda n: [line]) and not dated(lambda n: [line], card=False)


def test_a_full_day_on_a_card_says_more_than_a_year():
    found = dated(lambda n: ["Design since 1962", f"Dec. {n + 1}, 2026"])
    assert found == {name: (2026, 12, n + 1) for n, name in enumerate(NAMES)}


@pytest.mark.parametrize("before,after,first", [
    (["Lampe A", "Heute"], [], None), (["Heute im Haus"], [], "Lampe A"), (["Heute"], ["Mehr"], None)])
def test_dates_below_names_never_move_when_the_start_or_end_is_unclear(before, after, first):
    found = dated(lambda n: [f"Dec. {n + 1}, 2026"], before=before, after=after, card=False)
    assert found == ({name: (2026, 12, n + 1) for n, name in enumerate(NAMES)} if first else {})


def test_words_that_end_every_item_and_a_doubled_day_show_the_side():
    kinds = dated(lambda n: ["Meldung", f"Dec. {n + 1}, 2026"], after=["581 Treffer"], card=False)
    assert kinds == {name: (2026, 12, n + 1) for n, name in enumerate(NAMES)}
    for groups in (1, 2):
        blocks = [([*[f"Dec. {n + 1}, 2026"] * (2 if n < groups else 1), name, "Merken"], [name]) for n, name in enumerate(NAMES)]
        document = page("https://hall.example/", blocks, before=["Filme"], after=["Hinweis"])
        found = [when[2] for *_, when in dated_name_records(document, today=TODAY)]
        assert found == ([] if groups == 1 else list(range(1, 9)))


@pytest.mark.parametrize("before,rest,title", [
    (["Lampe A", "Ein langer Satz " * 5], ["Ein langer Satz " * 5], ""), (["Lampe A"], [], "Lampe A und mehr")])
def test_a_sentence_or_title_before_the_first_date_can_belong_to_an_item(before, rest, title):
    blocks = [([name, *rest, f"Dec. {2 * n + 1}, 2026"], [name]) for n, name in enumerate(NAMES)]
    document = page("https://hall.example/", [*blocks, (["Kontakt"], ["Kontakt"])], title=title, before=before)
    assert dated_name_records(document, today=TODAY) == ()


def test_two_dates_for_each_item_give_none():
    assert not dated(lambda n: [f"Dec. {n + 1}, 2026", f"Jan. {n + 1}, 2027"], card=False)


@pytest.mark.parametrize("today,line,expected", [
    (TODAY, "Jan. 3", (2027, 1, 3)), (date(2027, 1, 3), "Dec. 20", (2026, 12, 20)), (TODAY, "Freitag, 18. Dezember", (2026, 12, 18)), (TODAY, "Mar. 5, 2026", (2026, 3, 5)), (TODAY, "Mar 9", (2027, 3, 9))])
def test_a_day_without_a_year_is_the_closest_one(today, line, expected):
    blocks = [([line, name], [name]) for name in NAMES]
    assert {when for *_, when in dated_name_records(page("https://hall.example/", blocks), today=today)} == {expected}


def test_different_items_of_one_day_all_stay():
    blocks = [(["Dec. 24, 2026", name], [name]) for name in NAMES]
    document = page("https://hall.example/", blocks)
    for n, link in enumerate(document["links"]):
        link["url"] = f"https://hall.example/event?id={n}"
    rows = _linked_list_rows([capture(document)], show_urls=True, date_order="newest_first")
    assert len(rows["r", document["url"]].records) == len(NAMES)


def test_a_long_page_of_numbered_lines_is_read_quickly():
    from itertools import product
    from time import perf_counter

    words = ["".join(letters) for letters in product("abcdefghij", repeat=4)][:6000]
    started = perf_counter()
    for lines in ([f"Kapitel {n}" for n in range(6000)], [f"{word} {n % 28 + 1}" for n, word in enumerate(words)]):
        assert dated_name_records(page("https://hall.example/", [], before=lines), today=TODAY) == ()
    assert perf_counter() - started < 5


def reads(*urls):
    return [ToolResult("r", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "documents": [{"url": url, "text": "x"} for url in urls]})]


@settings(max_examples=60, deadline=None)
@given(st.lists(st.sampled_from(["lumora.com", "casaverde.com", "else.example"]), max_size=12), st.integers(0, 3))
def test_the_next_reads_alternate_and_start_with_the_site_read_least(hosts, opened):
    links = {f"https://{host}/{n}": "" for n, host in enumerate(hosts)}
    plans = [{"itemized": {"fields": [], "named_sources": SHOPS}}]
    ordered = _named_sources_in_turn(links, plans, reads(*(f"https://lumora.com/seen{n}" for n in range(opened))))
    assert set(ordered) == set(links)
    owners = ["lumora" if "lumora" in url else "casa" if "casa" in url else "" for url in ordered]
    for owner in ("lumora", "casa", ""):
        assert [url for url, own in zip(ordered, owners) if own == owner] == [
            url for url in links if ("lumora" if "lumora" in url else "casa" if "casa" in url else "") == owner]
    if opened and "casa" in owners:
        assert owners[0] == "casa"
    if "lumora" in owners and "casa" in owners:
        assert {*owners[:2]} == {"lumora", "casa"}
    assert "" not in owners or not any(owners[owners.index(""):])
    unnamed = [{"itemized": {"fields": []}}]
    assert list(_named_sources_in_turn(links, unnamed, [])) == list(links)


def test_a_list_of_names_opens_its_best_items_before_its_menu():
    document = cards("https://lumora.com/", [(f"Leuchte {n}", "NEU" if n == 5 else "") for n in range(8)])
    document["links"].append({"url": "https://lumora.com/hilfe", "text": "Hilfe"})
    receipt = ToolResult("r", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "documents": [document]})
    links = {"https://lumora.com/hilfe": "Hilfe", "https://else.example/a": "",
             **{link["url"]: link["text"] for link in document["links"][:8]}}
    plans = [{"description": "Leuchte neu", "itemized": {"fields": [{"label": "neu"}]}}]
    wanted = [{**plans[0], "itemized": {"fields": [{"label": "Hilfe"}]}}]
    assert next(iter(_best_listed_first(links, wanted, tuple(_name_lists([receipt], wanted))))) == "https://lumora.com/hilfe"
    ordered = list(_best_listed_first(links, plans, tuple(_name_lists([receipt], plans))))
    assert set(ordered) == set(links) and ordered[-1] == "https://lumora.com/hilfe"
    assert ordered[1] == document["links"][5]["url"]
