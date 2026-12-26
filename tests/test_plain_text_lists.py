"""A list written as plain text keeps each item's facts together."""
import pytest

from nullion.request_outcomes import register_excerpt_reference, register_field_reference
from nullion.tools import ToolResult

WINDOW = [{"start": "2026-11-24", "end": "2026-12-24"}]
PAGE = "https://shop.test/list"


def page(entries, *, heading=True, label=None, before="Menu\nBooks\n", after="\nAbout us\nTerms"):
    """Each entry is (name, maker, last line)."""
    text = before + "\n".join(f"{name}\n\n{maker}\n\n$12.00\n\n{last}\nADD" for name, maker, last in entries) + after
    links = [{"text": "Books", "url": "https://shop.test/books"}]
    for number, (name, maker, _) in enumerate(entries):
        links.append({"text": label(name, maker) if label else name, "url": f"https://shop.test/item/{number}",
                      "listing_content_link": True, **({"listing_heading_link": True} if heading else {})})
    return {"url": PAGE, "document_title": "清单", "atomic_text_capture": True, "text": text, "links": links}


def names(document, windows=WINDOW):
    return [document["text"][start:end].split("\n")[0] for start, end, _ in dated_text_records(document, windows)]


@pytest.mark.parametrize("day", ["On sale 12/1", "Verschijnt 1 december 2026", "公開 Dec 10", "2026-12-08", "8/12"])
def test_items_dated_after_a_label_are_found(day):
    document = page([(f"作品{n}", f"作者{n}", day) for n in range(4)])
    assert names(document) == [f"作品{n}" for n in range(4)]


def test_only_items_inside_the_window_are_found():
    days = ["12/1", "7/4", "12/8", "12/20", "3/3/2019"]
    document = page([(f"Item {n}", "Maker", f"Out {day}") for n, day in enumerate(days)])
    assert names(document) == ["Item 0", "Item 2", "Item 3"]


def test_a_card_link_of_several_lines_starts_an_item():
    document = page([(f"Card {n}", f"Maker {n}", "Dec 10, 2026") for n in range(3)], heading=False,
                    label=lambda name, maker: f"{name}\n{maker}")
    assert names(document) == ["Card 0", "Card 1", "Card 2"]


@pytest.mark.parametrize("change", ["no_window", "two_items", "no_dates", "partial_capture", "plain_links"])
def test_other_pages_are_not_lists(change):
    entries = [(f"Item {n}", "Maker", "5/5 stars" if change == "no_dates" else "Out 12/1")
               for n in range(2 if change == "two_items" else 4)]
    document = page(entries, heading=change != "plain_links")
    if change == "partial_capture":
        document["atomic_text_capture"] = False
    assert names(document, [] if change == "no_window" else WINDOW) == []


def test_the_last_item_does_not_take_the_rest_of_the_page():
    document = page([(f"Item {n}", "Maker", "Out 12/1") for n in range(4)], after="\nAbout us\n" + "Terms\n" * 40)
    start, end, _ = dated_text_records(document, WINDOW)[-1]
    assert "Out 12/1" in document["text"][start:end] and "Terms" not in document["text"][start:end]


@pytest.mark.parametrize("proof, kept", [(0, True), (1, False), (2, False)])
@pytest.mark.parametrize("before", ["Menu\nBooks\n", ""])  # The list can start the captured text.
def test_an_items_facts_come_from_its_own_record(proof, kept, before):
    document = page([(f"Item {n}", f"Maker {n}", "Out 12/1") for n in range(3)], before=before)
    read = ToolResult("r", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "documents": [document],
        "pages": [{"status": "completed", "read_kind": "text", "page_url": PAGE}]})
    store = PublicationEvidence()
    refs, links = [], []
    for start, end, index in dated_text_records(document, WINDOW):
        store.show_list_record("r", "/documents/0/text", start, document["text"][start:end], index)
        refs.append(register_excerpt_reference(read, "/documents/0/text", start, document["text"][start:end], publication=store))
        links.append(register_field_reference(read, f"/documents/0/links/{index}/url", document["links"][index]["url"],
                                              publication=store))
    store.admit([*refs, *links])
    plan = {"allow_alternative_items": True, "fields": [
        {"id": "maker", "kind": "fact", "label": "Maker", "required": True},
        {"id": "link", "kind": "source_link", "label": "Link", "link_authority": "item_page"}]}
    item = {"outcome": "x", "title": {"evidence_ref": refs[0], "quote": "Item 0"}, "fields": [
        {"id": "maker", "publication_status": "supported", "statement": f"Maker {proof}.",
         "evidence": {"evidence_ref": refs[proof]}},
        {"id": "link", "publication_status": "supported", "evidence": {"evidence_ref": links[proof]}}]}
    diagnostics = {}
    result, = _project_itemized_research([item], {"x": {"itemized": plan}}, {"r": read}, publication=store,
                                         diagnostics=diagnostics)
    maker, _ = result.presentation.fields
    reasons = {row["field"]: row["reason"] for row in diagnostics["unpublished_fields"]}
    assert bool(maker.value or maker.statement) is kept
    # Its own link belongs to the item, and is only unopened. Another item's link does not belong.
    assert (reasons.get("link") != "different_record") is kept, reasons
