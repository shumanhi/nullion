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
