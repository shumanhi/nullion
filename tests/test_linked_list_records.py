"""A list that links each item's price to the item is shown item by item."""
import json
from unittest.mock import patch

import pytest

from nullion.retained_work_context import research_document_context
from nullion.tools import ToolResult

SHOP = "https://shop.test/list"
# Names, reviews and prices as shops in four languages show them.
LABELS = [("Filament", "4.1", "$25.99"), ("线材", "4,3", "¥129"), ("فتيل", "٤٫٥", "٩٩ ر.س"), ("Fil", "4,6", "25,99 €")]


def shop(count=12, *, url=SHOP, label=LABELS[0], linked=True, menu=40, pad="", first=0):
    name, rating, price = label
    rows, links = [f"Department {n}" for n in range(menu)], []
    for n in range(first, first + count):
        item = f"{name} {chr(65 + n % 26)}{n}{pad}"
        rows += [item, rating, f"{price}{n}"]
        links.append({"text": item, "url": f"https://shop.test/item/{n}", "heading_link": True})
        if linked:
            links += [{"text": text, "url": f"https://shop.test/item/{n}"} for text in (rating, f"{price}{n}")]
    return document(url, "\n".join(rows), links)


def document(url, text, links=()):
    return {"url": url, "document_title": "Page", "atomic_text_capture": True, "truncated": False,
            "text": text, "text_length": len(text), "links": list(links)}


def rows(page):
    return [page["text"][start:end].split("\n") for start, end, _ in linked_list_records(page)]


@pytest.mark.parametrize("label", LABELS)
def test_each_item_keeps_its_own_price(label):
    page = shop(label=label)
    found = rows(page)
    assert len(found) == 12
    assert all(row[-1] == f"{label[2]}{n}" and row[0].endswith(str(n)) for n, row in enumerate(found))
    assert [page["links"][index]["url"] for *_, index in linked_list_records(page)] == [
        f"https://shop.test/item/{n}" for n in range(12)]


def test_other_lists_are_left_as_they_were():
    assert not rows(shop(linked=False))         # nothing ties a price to an item
    assert not rows(shop(2))                    # too few to be a list
    assert not rows({**shop(), "publisher_article": True})
    assert not rows({**shop(), "atomic_text_capture": False})
    names = [f"Story {chr(65 + n)}" for n in range(12)]
    stories = document(SHOP, "\n".join(f"{name}\nRead more" for name in names), [
        {"text": text, "url": f"https://shop.test/{name[-1]}", "heading_link": text == name}
        for name in names for text in (name, "Read more")])
    assert not rows(stories)                    # nothing to show but the names


def test_a_repeated_name_is_left_out():
    page = shop()
    page["text"] = page["text"].replace("Filament B1\n", "Filament A0\n")
    page["links"][3]["text"] = "Filament A0"
    assert all(row[0] != "Filament A0" for row in rows(page))


def read(number, *documents):
    return ToolResult(invocation_id=f"read-{number}", tool_name="browser_read_pages", status="completed", error=None, output={
        "result_kind": "browser_page_collection", "documents": list(documents),
        "pages": [{"status": "completed", "read_kind": "text", "page_url": page["url"]} for page in documents]})


def packet(*documents, reads=None, evidence=None, room=12000, **options):
    message = research_document_context(
        reads or [read(1, *documents)], lambda result: True, max_chars=room,
        publication=evidence or PublicationEvidence(), can_inspect=False,
        include_inspected_text=True, allow_partial_documents=True, displayed_excerpts={}, markdown_links=True,
        reads_finished=True, **{"destination_focus_terms": "filament price", "prefer_table_records": True, **options})
    text = message["content"][0]["text"]
    views = json.loads(next(line for line in text.splitlines() if line.startswith("[{")))
    return len(text), {page["source_url"]: page for view in views for page in view.get("documents", ())}


def listed(page):
    return [row["text"].split("\n") for row in page.get("linked_listing_records", ())]


ITEMS = [document(f"https://shop.test/item/{n}", " ".join(f"Sentence {k} about item {n}." for k in range(150)))
         for n in range(4)]


def test_the_writer_sees_every_item_with_its_price():
    size, pages = packet(shop(), *ITEMS)
    shown = listed(pages[SHOP])
    assert [row[-1] for row in shown] == [f"$25.99{n}" for n in range(12)]
    assert all(row.get("record_evidence_ref") for row in pages[SHOP]["linked_listing_records"])
    assert size <= 12000 + LISTED_ITEMS_CHARS


def test_item_pages_keep_their_room():
    def room(pages):
        return sum(len(window["value"]) for url, page in pages.items() if "/item/" in url for window in page["text_windows"])

    assert room(packet(shop(), *ITEMS)[1]) >= room(packet(shop(linked=False), *ITEMS)[1])


def test_related_items_on_other_pages_do_not_push_the_list_out():
    related = [document(f"https://shop.test/item/{n}", "\n".join(
        [*(f"Related item {n}-{k} with a longer name" for k in range(12)), ITEMS[0]["text"]]),
        [{"text": f"Related item {n}-{k} with a longer name", "url": f"https://shop.test/related/{n}-{k}",
          "heading_link": True, "listing_content_link": True} for k in range(12)]) for n in range(5)]
    assert len(listed(packet(shop(20), *related)[1][SHOP])) == 20


def test_long_lists_stay_within_their_room():
    size, pages = packet(shop(80, pad=" with a much longer name" * 4), *ITEMS)
    shown = len(listed(pages[SHOP]))
    assert shown >= 10 and size <= 12000 + LISTED_ITEMS_CHARS
    assert pages[SHOP]["linked_listing_records_omitted"] == 80 - shown


def test_an_item_on_two_lists_is_shown_once():
    other = "https://shop.test/list?page=2"
    _, pages = packet(shop(), shop(url=other, first=6))
    assert [row[-1] for url in (SHOP, other) for row in listed(pages[url])] == [f"$25.99{n}" for n in range(18)]


def test_long_addresses_that_are_not_shown_take_no_room():
    page = shop(12)
    for link in page["links"]:
        link["url"] += "?" + "tracking=1&" * 50
    assert len(listed(packet(page)[1][SHOP])) == 12


def test_one_long_item_does_not_end_the_list():
    page = shop(12)
    page["text"] = page["text"].replace("Filament C2\n4.1", "Filament C2\n" + "word " * 200 + "\n4.1")
    shown = packet(page)[1][SHOP]
    assert len(listed(shown)) == 11 and shown["linked_listing_records_omitted"] == 1


def test_item_pages_from_another_read_keep_their_room():
    """The rows of one read must not be paid for by the pages of another."""
    pages = [document(f"https://shop.test/thing/{n}", " ".join(f"Sentence {k} about thing {n}." for k in range(400)))
             for n in range(5)]

    def size():
        shown = packet(reads=[read(1, pages[0]), read(2, shop(20), *pages[1:])], room=8700)[1]
        return sum(len(window["value"]) for url, page in shown.items() if "/thing/" in url for window in page["text_windows"])

    with patch("nullion.retained_work_context.LISTED_ITEMS_CHARS", 0):
        before = size()
    assert size() >= before > 0


def test_a_long_list_of_something_else_leaves_room_for_the_shop():
    news = shop(60, url="https://news.test/", label=("Headline", "12 comments", "4 minutes "), first=200)
    pages = packet(shop(20), news)[1]
    assert len(listed(pages[SHOP])) >= 15 and listed(pages[news["url"]])
    pad = " with a much longer name" * 3
    longer = {**shop(60, pad=pad), "url": SHOP}
    shorter = shop(40, url="https://news.test/", label=("Headline", "12 comments", "4 minutes "), first=200, pad=pad)
    assert len(listed(packet(longer, shorter)[1][SHOP])) >= 8


def test_related_items_beside_a_product_do_not_take_the_lists_room():
    products = [{**shop(12, url=f"https://shop.test/item/{n}", first=100 * (n + 1), pad=" with a longer name"),
                 "document_title": f"Product {n}"} for n in range(5)]
    for page in products:
        page.update(observed_title=page["document_title"], observed_text=page["text"])
    pages = packet(reads=[read(1, shop(20)), read(2, *products)])[1]
    assert len(listed(pages[SHOP])) == 20


def test_a_short_name_inside_a_longer_one_is_kept():
    names = ["线材", "线材 黑色", "线材 白色", "线材 透明"]
    text = "\n".join(f"{name}\n¥{n}9" for n, name in enumerate(names, 1))
    links = [{"text": label, "url": f"https://shop.test/{n}", "heading_link": label == name}
             for n, name in enumerate(names, 1) for label in (name, f"¥{n}9")]
    assert rows(document(SHOP, text, links)) == [[name, f"¥{n}9"] for n, name in enumerate(names, 1)]


def test_the_same_words_with_another_link_are_another_item():
    other = shop(url="https://shop.test/list?seller=2")
    for link in other["links"]:
        link["url"] += "?seller=2"
    _, pages = packet(shop(), other)
    assert len(listed(pages[other["url"]])) == 12


def test_the_sampled_text_keeps_each_items_own_link():
    """An answer can quote the sampled text instead of the row. Its item still needs its link."""
    page = shop(6)
    for link in page["links"][::3]:
        link.update(listing_candidate=True, listing_content_link=True)
    records = packet(page)[1][SHOP]["linked_listing_records"]
    assert len([row for row in records if row.get("discovery_only")]) == 6 and len(records) == 12


def test_the_rows_do_not_count_as_a_ready_list():
    """A ready list stops the model from opening more pages. These rows only add details."""
    metrics = {}
    assert listed(packet(shop(), diagnostics=metrics)[1][SHOP])
    assert not metrics["projected_linked_listing_records"] and 0 < metrics["listed_items_extra_chars"] <= LISTED_ITEMS_CHARS


@pytest.mark.parametrize("dates", [None, (), []])
def test_no_date_range_is_needed(dates):
    assert len(listed(packet(shop(), record_windows=dates)[1][SHOP])) == 12


def test_an_advert_inside_a_row_does_not_give_the_item_its_price():
    """Without links, the advert's price is unclear on the page. The shorter row must not hide that."""
    lines, links = [], []
    for n, name in enumerate(("Lampe Dune", "Lampe Corail", "Lampe Brume")):
        price = f"{n + 2}5,99 €"
        lines += [name, *(("Annonce : Lampe Emma", "9,99 €") if n < 2 else ()), price]
        links += [{"text": label, "url": f"https://shop.test/{n}", "heading_link": label == name} for label in (name, price)]
    page, evidence = document(SHOP, "\n".join(lines), links), PublicationEvidence()
    result = read(1, page)
    shown = packet(reads=[result], evidence=evidence)[1][SHOP]["linked_listing_records"]
    row, native = shown[0]["record_evidence_ref"], {result.invocation_id: result}
    assert evidence.resolve({"evidence_ref": row, "quote": "9,99 €"}, native) == (None, "quote_ambiguous")
    assert evidence.resolve({"evidence_ref": row, "quote": "25,99 €"}, native)[0]
    assert evidence.resolve({"evidence_ref": row, "quote": "Lampe Dune"}, native)[0]
    # A name alone is not enough, but words that stand once on the page are.
    assert not evidence.resolve({"evidence_ref": row, "quote": "9,99 €", "context": "Lampe Dune"}, native)[0]
    around = "Lampe Dune\nAnnonce : Lampe Emma\n9,99 €"
    assert evidence.resolve({"evidence_ref": row, "quote": "9,99 €", "context": around}, native)[0]
    for changed in ({"links": []}, {"text": "[redacted]"}, {"text": None}, {"links": [{**links[0], "text": None}]}):
        stored = {result.invocation_id: read(1, {**page, **changed})}
        assert evidence.resolve({"evidence_ref": row, "quote": "9,99 €"}, stored) == (None, "quote_ambiguous")


def test_a_name_written_in_other_capitals_still_counts():
    """The name can run on into words the list does not link."""
    lines, links = [], []
    for n, price in enumerate(("21,99 €", "22,99 €", "23,99 €")):
        lines += [f"Lampe Dune {n}", f"{n}1 cm, Noir", price]
        links += [{"text": text, "url": f"https://shop.test/{n}", "heading_link": text != price}
                  for text in (f"Lampe Dune {n}", price)]
    evidence, result = PublicationEvidence(), read(1, document(SHOP, "\n".join(lines), links))
    row = packet(reads=[result], evidence=evidence)[1][SHOP]["linked_listing_records"][1]["record_evidence_ref"]
    named = {"evidence_ref": row, "quote": "lampe dune 1 11 cm, noir"}
    assert evidence.resolve(named, {result.invocation_id: result}, item_title=True)[0]


def test_a_question_that_wants_no_items_is_unchanged():
    _, pages = packet(shop(), *ITEMS, prefer_table_records=False)
    assert not listed(pages[SHOP])


def written(page, pick, **options):
    """The names published when the answer step picks the first row with ``pick``."""
    from types import SimpleNamespace

    from nullion.request_outcomes import research_answer_definition
    from tests.writer_rounds import write_research

    evidence, candidates, result = PublicationEvidence(), {}, read(1, page)
    shown = packet(reads=[result], evidence=evidence, displayed_candidate_titles=candidates, **options)[1][SHOP]
    row = next(row["record_evidence_ref"] for row in shown["linked_listing_records"] if row.get("record_evidence_ref"))
    outcomes = {"shop": {"kind": "fact", "itemized": {"allow_alternative_items": True, "minimum": 3, "fields": [
        {"id": "price", "label": "Price", "kind": "fact"}]}}}
    definition, diagnostics = research_answer_definition(SimpleNamespace(outcomes=outcomes)), {}
    reply = {"stop_reason": "tool_use", "content": [{"type": "tool_use", "id": "1", "name": definition["name"], "input": {
        "items": [{"outcome": "shop", "candidate_id": row, "fields": {}, **pick}]}}]}
    call = write_research(lambda **_: reply, {"tools": [definition]}, definition, outcomes=outcomes,
                          candidates=candidates, diagnostics=diagnostics)["content"][0]["input"]
    titles = [item["title"] for item in call["items"]]
    assert all(evidence.resolve(title, {result.invocation_id: result}, item_title=True)[0] for title in titles)
    return [title["quote"] for title in titles]


@pytest.mark.parametrize("label", LABELS)
@pytest.mark.parametrize("pick", [{}, {"candidate_name": " "}, {"candidate_name": None}])
def test_a_picked_row_brings_its_own_name(label, pick):
    assert written(shop(label=label), pick) == [f"{label[0]} A0"]


def test_a_long_name_is_kept_whole():
    name = "Filament A0" + " with a long name" * 14
    assert len(name) > 180 and written(shop(4, pad=" with a long name" * 14), {}) == [name]


def test_the_name_the_answer_gives_is_used_first():
    assert written(shop(pad=" black, 1 kg"), {"candidate_name": "Filament A0"}) == ["Filament A0"]


@pytest.mark.parametrize("pick", [{}, {"candidate_name": "Filament A0"}])
def test_a_name_repeated_in_its_own_description_still_names_the_row(pick):
    page = shop()
    page["text"] = page["text"].replace("Filament A0\n", "Filament A0\nThe Filament A0 prints well\n")
    assert written(page, pick) == ["Filament A0"]


def test_the_heading_of_a_dated_list_is_not_taken_for_a_name():
    """A list grouped by day links its days. Such a row needs the name the answer gives."""
    text, links = [], []
    for n in range(8):
        day = f"March {n + 10}, 2026"
        text += [day, f"Concert {chr(65 + n)}{n}", f"Hall {n}"]
        links.append({"text": day, "url": f"https://shop.test/{n}", "listing_heading_link": True,
                      "listing_candidate": True, "listing_content_link": True})
    page = document(SHOP, "\n".join(text), links)
    march = {"record_windows": [{"start": "2026-03-01", "end": "2026-03-31"}]}
    assert written(page, {}, **march) == []
    assert written(page, {"candidate_name": "Concert A0"}, **march) == ["Concert A0"]
