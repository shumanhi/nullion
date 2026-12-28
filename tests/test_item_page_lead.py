"""The top of an opened item's own page stays visible beside tables and menus."""
import json

import pytest

from nullion.source_context_projection import compact_native_document_evidence


def item_page(name, facts, *, table="", notes=(), address=120):
    """A detail page: its name, options, then main facts, with longer notes below."""
    options = [f"Option {n}" for n in range(1, 13)]
    top = "\n".join((name, *options, *facts))
    notes = notes or [f"Note {n}. This sentence describes materials, care and use at some length." for n in range(1, 40)]
    text = top + "\n" + "\n".join(notes)
    page = {"url": "https://shop.example/items/" + "/".join(["section"] * address) + "/" + str(len(name)),
            "observed_title": name, "document_title": name, "observed_text": text[:2000], "text": text,
            "text_length": len(text), "truncated": False, "atomic_text_capture": True, "links": []}
    if table:
        page.update(table_text=table, table_headers=[])
    return page, top


def menu_page(index):
    text = f"Section {index}\n" + "Books\nMusic\nGarden\nSports\n" * 120
    return {"url": f"https://shop.example/menu/{index}", "document_title": f"Menu {index}", "text": text,
            "text_length": len(text), "truncated": False, "atomic_text_capture": True, "links": []}


def project(documents, room, **options):
    output = {"result_kind": "browser_page_collection", "documents": documents}
    original = json.dumps(output)
    view = compact_native_document_evidence(output, max_chars=room,
                                            prefer_complete_text=True, reads_finished=True, **options)
    assert json.dumps(output) == original
    for row in view["document_evidence"]:
        document = next(page for page in documents if page["url"] == row["source_url"])
        for window in row["text_windows"]:
            field = window["json_pointer"].rsplit("/", 1)[1]
            start = window["offset"]
            assert document[field][start:start + window["length"]] == window["value"]
    return {row["source_url"]: row["text_windows"] for row in view["document_evidence"]}


CASES = [
    ("Alder Spool", ("3.6 out of 5", "6 ratings", "$27.06")),
    ("Harbor Lights Concert", ("Sat, 9 Jan, 19:30", "Pier Hall", "€18,00")),
    ("温かいランプ", ("4.5", "12,800円", "在庫あり")),
]


TABLE = "\n".join("\t".join((f"Row {n}", *(f"value {n}.{k} of another item" for k in range(7)))) for n in range(20))


@pytest.mark.parametrize("name, facts", CASES)
def test_a_comparison_table_and_menus_leave_the_top_of_the_item_page(name, facts):
    page, top = item_page(name, facts, table=TABLE)
    other, other_top = item_page("Other " + name, facts[::-1], table=TABLE)
    shown = project([menu_page(1), page, other, menu_page(2)], 6500, focus_terms=frozenset(("materials", "care")))
    for document, lead in ((page, top), (other, other_top)):
        windows = shown[document["url"]]
        assert any(w["offset"] == 0 and w["value"].startswith(lead) for w in windows), windows
        spans = sorted((w["offset"], w["offset"] + w["length"]) for w in windows
                       if w["json_pointer"].endswith("/observed_text"))
        assert all(left[1] <= right[0] for left, right in zip(spans, spans[1:]))


def test_pages_without_one_item_are_not_given_a_lead():
    shown = project([menu_page(1), menu_page(2)], 3000)
    assert all(not w["json_pointer"].endswith("/observed_text") for windows in shown.values() for w in windows)
