"""Pages of links are shown as links, and every source marker becomes a link or disappears."""
import json
import time

import pytest

from nullion.request_outcomes import register_excerpt_reference, register_field_reference, render_answer_citations
from nullion.source_context_projection import link_page_entries
from nullion.tools import ToolResult

HOME = "https://news.test/"


def page(labels, body="", **extra):
    links = [{"url": f"{HOME}{n}", "text": label, "listing_content_link": True} for n, label in enumerate(labels)]
    value = "\n".join(labels) + "\n" + body
    return {"url": HOME, "text": value, "text_length": len(value), "atomic_text_capture": True, "links": links, **extra}


def render(answer, document):
    result = ToolResult("read", "browser_read_pages", "completed",
                        {"result_kind": "browser_page_collection", "documents": [document]})
    refs = {"text": register_excerpt_reference(result, "/documents/0/text", 0, document["text"][:12])}
    refs.update({f"row{n}": register_excerpt_reference(result, f"/documents/0/links/{n}/text", 0, link["text"])
                 for n, link in enumerate(document["links"])})
    refs["none"] = "E" + "0" * 16
    _, text = render_answer_citations(answer.format(**{k: f"[[{v}]]" for k, v in refs.items()}), {}, [result], None,
                                      lambda _: True)
    return text


def rows(document):
    return [row.label for _, _, row in link_page_entries(document) if row]


@pytest.mark.parametrize("name", ["Storm closes airport", "嵐で空港が閉鎖された", "Tormenta cierra aeropuerto"])
def test_only_pages_made_of_links_become_rows(name):
    labels = [f"{name} {n}" for n in range(8)]
    assert rows(page(labels)) == labels
    assert not rows(page(labels, body="Own words. " * 60))
    assert not rows(page(labels, publisher_article=True))
    assert not rows(page(labels, table_text="a\tb"))
    assert not rows(page(labels[:4]))


@pytest.mark.parametrize("before,after", [
    ("5 Dec 19:30", ""), ("", "$ 24.99"), ("警報：空港は18時まで閉鎖", "1.200 €"),
])
def test_text_beside_links_is_kept_in_page_order(before, after):
    labels = [f"Winter concert at the town hall number {n}" for n in range(8)]
    document = page(labels)
    document["text"] = "\n".join(line for label in labels for line in (before, label, after) if line)
    entries = link_page_entries(document)
    assert "\n".join(text for _, text, _ in entries) == document["text"].strip()
    assert all(document["text"][start:start + len(text)] == text for start, text, _ in entries)
    assert all(text == row.label for _, text, row in entries if row)


@pytest.mark.parametrize("line,label", [("Dec 12 19:30", "12"), ("Airlines AIR deal closes 5 pm", "AI")])
def test_a_label_inside_a_line_never_splits_it(line, label):
    stories = [f"Winter concert at the town hall number {n}" for n in range(8)]
    document = page([stories[0], label, *stories[1:]])
    document["text"] = "\n".join([stories[0], line, *stories[1:], label])
    entries = link_page_entries(document)
    assert "\n".join(text for _, text, _ in entries) == document["text"]
    assert (line, None) in [(text, row) for _, text, row in entries]


def test_an_image_link_named_again_at_the_end_does_not_move_the_stories():
    stories = [f"Winter concert at the town hall number {n}" for n in range(8)]
    document = page(["Example Venue", *stories])
    document["text"] = "\n".join([*(f"{n} Dec 19:30\n{story}" for n, story in enumerate(stories)), "Example Venue"])
    entries = link_page_entries(document)
    assert [text for _, text, _ in entries][:4] == ["0 Dec 19:30", stories[0], "1 Dec 19:30", stories[1]]
    assert rows(document) == [*stories, "Example Venue"]


@pytest.mark.parametrize("answer,expected", [
    ("A ({row0})", "A ([Story 0](https://news.test/0))\n\nLinked pages unchecked."),
    ("A ({none})", "A"),
    ("A ({none}, {none}).", "A."),
    ("A ({none}, {row1})", "A ([Story 1](https://news.test/1))\n\nLinked pages unchecked."),
    ("A {none}.", "A."),
    ("A. [{none}, {none}, {none}]\nB", "A.\nB"),
    ("A {none}, {none}; {none}\nB", "A\nB"),
    ("A。【{none}】", "A。"),
    ("A. [{none}, {text}]", "A. ([news.test](https://news.test/))"),
    ("A {none}, {text}", "A [news.test](https://news.test/)"),
    ("A{text}", "A [news.test](https://news.test/)"),
    ("A ({text}). B ({text})", "A ([news.test](https://news.test/)). B"),
    ("- A ({text})\n- B ({text})", "- A ([news.test](https://news.test/))\n- B ([news.test](https://news.test/))"),
    ("A ({text}). [C](https://news.test/) B ({text})",
     "A ([news.test](https://news.test/)). [news.test](https://news.test/) B ([news.test](https://news.test/))"),
    ("見出し（{none}）", "見出し"),
    ("A ( {none} ) [{none}]", "A"),
    ("A (in 2024, {none})", "A (in 2024)"),
    ("A (see {text})", "A (see [news.test](https://news.test/))"),
    ("A (see notes)", "A (see notes)"),
])
def test_markers_link_their_own_source_or_disappear(answer, expected):
    assert render(answer, page([f"Story {n}" for n in range(8)])) == expected


def test_a_link_with_credentials_is_never_published():
    document = page([f"Story {n}" for n in range(8)])
    document["links"][0]["url"] = "https://user:secret@news.test/0"
    assert render("A ({row0})", document) == "A"


def test_a_listed_story_that_was_opened_keeps_its_proof():
    listing = page([f"Story {n}" for n in range(8)])
    article = {"url": f"{HOME}0", "text": "The airport reopened at noon.", "atomic_text_capture": True, "links": []}
    result = ToolResult("read", "browser_read_pages", "completed",
                        {"result_kind": "browser_page_collection", "documents": [listing, article]})
    row = register_excerpt_reference(result, "/documents/0/links/0/text", 0, "Story 0")
    proof = register_excerpt_reference(result, "/documents/1/text", 0, article["text"])
    _, text = render_answer_citations(f"[Story 0]([[{row}]]) reopened ([[{proof}]]).", {}, [result], None, lambda _: True)
    assert text == "[Story 0](https://news.test/0) reopened ([news.test](https://news.test/0))."


def test_a_redirected_story_keeps_the_unchecked_note():
    listing = page([f"Story {n}" for n in range(8)])
    article = {"url": f"{HOME}2026/0", "text": "The airport reopened at noon.", "atomic_text_capture": True, "links": []}
    result = ToolResult("read", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "documents": [listing, article],
        "pages": [{"status": "completed", "read_kind": "text", "requested_url": HOME, "page_url": HOME},
                  {"status": "completed", "read_kind": "text", "requested_url": f"{HOME}0", "page_url": article["url"]}]})
    row = register_excerpt_reference(result, "/documents/0/links/0/text", 0, "Story 0")
    _, text = render_answer_citations(f"[Story 0]([[{row}]])", {}, [result], None, lambda _: True)
    assert text == "[Story 0](https://news.test/0)\n\nLinked pages unchecked."


@pytest.mark.parametrize("filler", [" " * 40000, "(" + " " * 40000, "[" + " " * 30000])
def test_long_runs_of_spaces_stay_fast(filler):
    started = time.monotonic()
    render("A ({row0})" + filler.replace("{", ""), page([f"Story {n}" for n in range(8)]))
    assert time.monotonic() - started < 1


def test_a_machine_readable_answer_stays_parseable():
    assert "unchecked" not in render('{{"story": "{row0}"}}', page([f"Story {n}" for n in range(8)]))


def packet(documents):
    from nullion.agent_turn.writer import _record_projection_options
    from nullion.retained_work_context import research_document_context

    result = ToolResult("read", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "documents": documents,
        "pages": [{"page_url": d["url"], "requested_url": d["url"], "status": "completed", "read_kind": "text"}
                  for d in documents]})
    message = research_document_context([result], lambda _: True, include_inspected_text=True, max_chars=16000,
        diagnostics={}, **_record_projection_options([{"id": "a", "kind": "fact", "required": True}], ()))
    value = message["content"][0]["text"]
    views = json.loads(next(line for line in value.splitlines() if line.startswith("[{")))
    return result, [document for view in views for document in view["documents"]]


def test_prices_beside_links_reach_the_model_with_their_links():
    labels = [f"Stainless steel kitchen kettle model number {n}" for n in range(30)]
    document = page(labels)
    document["text"] = "\n".join(f"{label}\n$ {n}.99" for n, label in enumerate(labels))
    _, (shown,) = packet([{**document, "text_length": len(document["text"]), "truncated": False}])
    records = [record["text"] for record in shown["linked_listing_records"]]
    assert records == document["text"].splitlines()
    assert not shown["text_windows"] and "linked_listing_records_omitted" not in shown


def test_a_page_that_does_not_fit_says_so_and_never_claims_a_full_review():
    _, (shown,) = packet([page([f"Story about something happening {n}" for n in range(400)], truncated=False)])
    assert shown["linked_listing_records_omitted"] == 400 - len(shown["linked_listing_records"])
    assert "complete_text_evidence_ref" not in shown


def test_several_front_pages_keep_every_story_and_their_own_source_ids():
    pages = []
    for site in "ab":
        document = page([f"Story about something {site} {n}" for n in range(60)], truncated=False)
        document["url"] = f"https://{site}.test/"
        document["links"] = [{**link, "url": f"https://{site}.test/{n}"} for n, link in enumerate(document["links"])]
        pages.append(document)
    _, shown = packet(pages)
    text = json.dumps(shown)
    assert all(f"Story about something {site} {n}" in text for site in "ab" for n in range(60))
    assert all("opened_source_evidence_ref" in document for document in shown)


def test_a_crowded_page_keeps_its_stories_and_the_times_beside_them():
    labels = [f"Story about something happening today {n}" for n in range(150)]
    document = page(labels, truncated=False)
    document["text"] = "\n".join(f"{n} min ago\n{label}" for n, label in enumerate(labels))
    document["text_length"] = len(document["text"])
    result, (shown,) = packet([document])
    records = shown["linked_listing_records"]
    stories = [r["text"] for r in records if "record_evidence_ref" in r]
    assert stories == labels[:len(stories)] and len(stories) > 40
    texts = [r["text"] for r in records]
    assert all(texts[texts.index(story) - 1] == f"{n} min ago" for n, story in enumerate(stories))
    assert shown["linked_listing_records_omitted"]


@pytest.mark.parametrize("withheld", [False, True])
def test_a_price_is_never_shown_under_another_product(withheld):
    labels = [f"Kettle {n} " + "with a long product description " * (1 + n % 7) for n in range(80)]
    labels = [label.strip() for label in labels]
    document = page(labels, truncated=False)
    document["text"] = "\n".join(f"{label}\n$ {n}.99" for n, label in enumerate(labels))
    document["text_length"] = len(document["text"])
    if withheld:
        document["links"][5]["url"] += "?token=abcdef0123456789"
    result, (shown,) = packet([document])
    texts = [record["text"] for record in shown["linked_listing_records"]]
    assert document["text"].startswith("\n".join(texts))
    # Every price can be cited, through the page text it belongs to.
    cited = [place for place in result.response_requirements["_citable_source_excerpts"].values()
             if place["pointer"] == "/documents/0/text"]
    end = len("\n".join(texts))
    assert any(place["offset"] < end == place["offset"] + place["length"] for place in cited)


@pytest.mark.parametrize("secret", ["sk-abcdefghijklmnopqrstuvwxyz123456", "password: hunter2hunter2"])
def test_a_secret_beside_links_is_never_shown(secret):
    labels = [f"Story about something happening today {n}" for n in range(12)]
    document = page(labels, truncated=False)
    document["text"] = "\n".join([*labels[:6], secret, *labels[6:]])
    document["text_length"] = len(document["text"])
    _, shown = packet([document])
    assert secret.split()[-1] not in json.dumps(shown)


def test_a_time_at_the_cut_is_not_left_under_the_previous_story():
    labels = [f"Winter concert at the town hall number {n}" for n in range(150)]
    document = page(labels, truncated=False)
    document["text"] = "\n".join(f"{n} Dec 19:30\n{label}" for n, label in enumerate(labels))
    document["text_length"] = len(document["text"])
    _, (shown,) = packet([document])
    assert shown["linked_listing_records_omitted"]
    assert shown["linked_listing_records"][-1]["text"] in labels


def test_account_records_never_leave_empty_brackets():
    """Calendar entries have no public page, so their source IDs disappear completely."""
    events = [{"summary": "Reservation", "start": "2026-12-21T18:30:00"}, {"summary": "عيد", "start": "2026-12-25"}]
    result = ToolResult("read", "calendar_list", "completed", {"events": events})
    a, b = (register_field_reference(result, f"/events/{n}/summary", event["summary"]) for n, event in enumerate(events))
    answer = f"- **18:30** Reservation. [[[{a}]], [[{b}]], [[{a}]]]\n- عيد ([[{b}]])\n\nBoth remain. [[{a}]], [[{b}]]"
    _, text = render_answer_citations(answer, {}, [result], None, lambda _: True)
    assert text == "- **18:30** Reservation.\n- عيد\n\nBoth remain."


def test_a_quote_cited_under_the_wrong_passage_still_finds_its_own():
    from nullion.request_outcomes import _resolve_excerpt_reference
    from nullion.retained_work_context import research_document_context

    labels = [f"Winter concert at the town hall number {n}" for n in range(30)]
    document = page(labels)
    document["text"] = "\n".join(line for n, label in enumerate(labels) for line in (f"{n + 1} Dec 19:30", label))
    result = ToolResult("read", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "documents": [document],
        "pages": [{"status": "completed", "read_kind": "text", "requested_url": HOME, "page_url": HOME}]})
    shown = {}
    message = research_document_context([result], lambda _: True, include_inspected_text=True, max_chars=16000,
                                        displayed_excerpts=shown)
    view = json.loads(next(line for line in message["content"][0]["text"].splitlines() if line.startswith("[{")))
    records = view[0]["documents"][0]["linked_listing_records"]
    first, *later = [row["text_evidence_ref"] for row in records if "text_evidence_ref" in row]
    assert later
    late = next(line for line in shown[later[0]].splitlines() if line.endswith("19:30"))
    found = _resolve_excerpt_reference({"evidence_ref": first, "quote": late}, [result], displayed_excerpts=shown)
    assert found["value"] == late and document["text"][found["offset"]:].startswith(late)


@pytest.mark.parametrize("kind", ["NewsArticle", "LiveBlogPosting"])
@pytest.mark.parametrize("about,article", [("https://news.test/live", True), ("https://news.test/other", False)])
def test_an_article_can_embed_the_page_it_belongs_to(kind, about, article):
    from nullion.plugins.browser_plugin.page_metadata import captured_page_evidence

    data = {"@context": "https://schema.org", "@type": kind, "headline": "嵐の最新情報",
            "mainEntityOfPage": {"@type": "WebPage", "url": about}}
    evidence = captured_page_evidence(
        [f'<script type="application/ld+json">{json.dumps(data)}</script>'], "https://news.test/live")
    assert (evidence[3] == "publisher_article") is article


@pytest.mark.parametrize("owner", [
    {"@type": "Organization", "name": "北部新聞", "telephone": "+81 3 0000 0000", "url": "https://news.test/"},
    {"@type": "Product", "name": "雨具", "sku": "R-1", "url": "https://news.test/"}])
def test_a_teaser_cannot_turn_the_page_it_appears_on_into_an_article(owner):
    from nullion.plugins.browser_plugin.page_metadata import captured_page_evidence

    teaser = {"@type": "NewsArticle", "headline": "嵐の最新情報", "url": "https://news.test/storm",
              "mainEntityOfPage": {"@type": "WebPage", "url": "https://news.test/"}}

    def read(*records):
        data = {"@context": "https://schema.org", "@graph": list(records)}
        return captured_page_evidence([f'<script type="application/ld+json">{json.dumps(data)}</script>'],
                                      "https://news.test/")

    assert read(owner, teaser) == read(owner)
    assert read(owner)[3] is None and read(owner)[0]


@pytest.mark.parametrize("article", [True, False])
def test_a_live_page_offers_its_summary_as_citable_page_text(article):
    """Its update cards may tease other stories, so an article shows them as page text only."""
    from nullion.agent_turn.writer import _record_projection_options
    from nullion.research_evidence_nodes import PublicationEvidence
    from nullion.retained_work_context import research_document_context

    cards = [{"title": f"Update {n}", "detail": f"Rain fell for {n + 2} hours in the north. " * 3} for n in range(6)]
    text = "Storm live\n" + "\n".join(f"{card['title']}\n{card['detail']}" for card in cards)
    document = {"url": f"{HOME}live", "document_title": "Storm live", "text": text, "text_length": len(text),
                "atomic_text_capture": True, "links": [], "section_records": cards,
                **({"publisher_article": True} if article else {})}
    result = ToolResult("read", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "documents": [document],
        "pages": [{"status": "completed", "read_kind": "text", "requested_url": f"{HOME}live", "page_url": f"{HOME}live"}]})
    outcomes = [{"id": "x", "kind": "fact", "required": True, "itemized": {"articles_as_items": True, "fields": [
        {"id": "v", "kind": "fact", "label": "What happened", "required": True}]}}]
    message = research_document_context([result], lambda _: True, include_inspected_text=True, max_chars=16000,
        publication=PublicationEvidence(), articles_as_items=True, **_record_projection_options(outcomes, ()))
    view = json.loads(next(line for line in message["content"][0]["text"].splitlines() if line.startswith("[{")))
    shown = view[0]["documents"][0]
    assert bool(shown.get("section_records")) is not article
    if article:
        assert any("Rain fell" in window["value"] for window in shown["text_windows"])


LISTING = "Live\n52 min ago\n{}\nA longer summary of what happened at the airport today."


def render_listing(answer, label, quote=None):
    document = page([label] + [f"Other story about the harbour {n}" for n in range(7)])
    result = ToolResult("read", "browser_read_pages", "completed",
                        {"result_kind": "browser_page_collection", "documents": [document]})
    ref = register_excerpt_reference(result, "/documents/0/links/0/text", 0, label)
    return render_answer_citations(answer.replace("ROW", f"[[{ref}]]"), {}, [result], None, lambda _: True,
                                   quotes={ref: [quote]} if quote else None)[1]


@pytest.mark.parametrize("headline", ["Storm closes the northern airport", "嵐のため北部の空港が閉鎖", "The Body"])
def test_a_bare_marker_reads_as_the_headline_the_writer_quoted(headline):
    label = LISTING.format(headline)
    assert f"[{headline}]({HOME}0)" in render_listing("Travel is disrupted. ROW", label, quote=headline)
    # Without the quote, or with other words, nothing says which line is the headline.
    for quote in (None, "Storm", "A headline from another page"):
        assert f"[news.test]({HOME}0)" in render_listing("Travel is disrupted. ROW", label, quote=quote)
    assert f"[{headline}]({HOME}0)" in render_listing("Travel is disrupted. ROW", headline)


@pytest.mark.parametrize("answer", ["{}. ROW", "- ROW: {}", "**{}** ROW"])
def test_a_headline_already_on_the_line_is_not_repeated(answer):
    headline = "Storm closes the northern airport"
    text = render_listing(answer.format(headline), headline)
    assert text.count(headline) == 1 and f"[news.test]({HOME}0)" in text


@pytest.mark.parametrize("before,after", [("", ""), ("Here: ", " Done."), ("```json\n", "\n```")])
def test_a_headline_never_breaks_json_in_the_answer(before, after):
    text = render_listing(before + '{"note": "Flooding. ROW"}' + after, 'Mayor says "never again" after the flood')
    assert json.loads(text[text.index("{"):text.rindex("}") + 1])["note"].startswith("Flooding.")
