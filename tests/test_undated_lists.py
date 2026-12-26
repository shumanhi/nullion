"""An undated list is shown by its records, not by the menu above it."""
import json

import pytest

from nullion.research_evidence_nodes import named_text_records
from nullion.source_context_projection import READ_HANDLES, compact_native_document_evidence


def page(count, *, lines=3, names=lambda n: f"書名{n} 小説", menu=("Hello, sign in", "Orders", "0")):
    rows = [*menu, *("Department" for _ in range(30))]
    for n in range(count):
        rows += [names(n), *(f"Detail {n} {k}" for k in range(lines - 1))]
    heads = [*menu, *(names(n) for n in range(count))]
    return {"url": "https://shop.test/picks", "document_title": "Picks", "atomic_text_capture": True, "text": "\n".join(rows),
            "links": [{"text": name, "url": f"https://shop.test/{n}", "listing_heading_link": True} for n, name in enumerate(heads)]}


def names(document):
    return [document["text"][a:b].split("\n")[0] for a, b, _ in named_text_records(document)]


def test_the_records_are_found_below_the_menu():
    assert names(page(8)) == [f"書名{n} 小説" for n in range(8)]


def test_each_record_points_to_its_own_link():
    document = page(8)
    assert all(document["links"][index]["text"] == document["text"][start:end].split("\n")[0]
               for start, end, index in named_text_records(document))


# Too few, a menu of single lines, repeated buttons, and page numbers.
@pytest.mark.parametrize("document", [
    page(5), page(8, lines=1), page(8, names=lambda n: "View details"), page(8, names=lambda n: str(n))])
def test_menus_and_buttons_are_not_a_list(document):
    assert names(document) == []


def test_long_records_stop_at_a_line_end():
    document = page(8, lines=40)
    for start, end, _ in named_text_records(document):
        assert end - start <= 300 and document["text"][end:end + 1] in ("\n", "")


def test_unused_handles_take_no_room_from_page_text():
    documents = [{"url": f"https://a.test/{n}", "document_title": f"Page {n}", "atomic_text_capture": True, "truncated": False,
                  "text": (text := " ".join(f"Sentence {k} of page {n}." for k in range(200))), "text_length": len(text)}
                 for n in range(4)]
    output = {"result_kind": "browser_page_collection", "documents": documents,
              "pages": [{"status": "completed", "page_url": d["url"]} for d in documents]}
    shown = {}
    for finished in (True, False):
        view = compact_native_document_evidence(output, max_chars=4000, reads_finished=finished, include_guidance=False)
        shown[finished] = sum(len(w["value"]) for row in view["document_evidence"] for w in row["text_windows"])
        for row in view["document_evidence"]:
            for key in READ_HANDLES if finished else ():
                row.pop(key, None)
        assert len(json.dumps(view, ensure_ascii=False)) <= 4000
    assert shown[True] > shown[False]


def entries(*lengths, unlinked=()):
    """A list whose entries differ in length. An unlinked entry starts with plain text."""
    rows = [[f"書名{n} 小説", f"著者{n}", *(f"Note {n} {k}" for k in range(length - 3)), f"Dec {n + 3}, 2026"]
            for n, length in enumerate(lengths)]
    return {"url": "https://shop.test/new", "document_title": "New", "atomic_text_capture": True,
            "text": "\n".join("\n".join(row) for row in rows),
            "links": [{"text": row[0], "url": f"https://shop.test/{n}", "listing_heading_link": True}
                      for n, row in enumerate(rows) if n not in unlinked]}


@pytest.mark.parametrize("find", [named_text_records, lambda document: dated_text_records(
    document, [{"start": "2026-12-01", "end": "2026-12-31"}])])
def test_an_entry_keeps_its_last_line_but_never_the_next_entry(find):
    longer = entries(*[5, 4, 4] * 4)
    assert [longer["text"][a:b].split("\n")[-1] for a, b, _ in find(longer)][:11] == [f"Dec {n + 3}, 2026" for n in range(11)]
    missing = entries(*[4] * 9, unlinked={3})
    shown = [missing["text"][a:b] for a, b, _ in find(missing)]
    assert len(shown) == 8 and not any("著者3" in text for text in shown)
