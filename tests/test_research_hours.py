"""Regular hours are not confirmed for a day that the page itself says something about."""
from datetime import date, timedelta

import pytest
from hypothesis import given, settings, strategies as st

from nullion.request_outcomes import register_excerpt_reference, register_field_reference
from nullion.research_presentation import render_research_items
from nullion.tools import ToolResult

FRIDAY = date(2026, 12, 25)
HOURS = "Monday - Sunday 9 AM - 5 PM"
NAME = "市立美術館"


def shown(line, days=(FRIDAY,)):
    return dated_lines(f"{NAME}\n{HOURS}\n{line}\nTickets", HOURS, days)


@pytest.mark.parametrize("line", [
    "December 25 Closed", "Closed 25th of December", "Closed 25 and 26 December", "24, 25 and 26 December closed",
    "25. und 26. Dezember geschlossen", "Fermé 1er mai, 25 décembre", "Cerrado: 1 de enero, 25 de diciembre",
    "12月25日 休館", "2026年12月25日 休館", "12월 25일 휴관", "25 दिसंबर बंद", "25 ธันวาคม ปิด", "25.12. geschlossen", "12/25 closed",
    "December 25 £10 entry", "25/12 €5 entrée", "December 25 ¥1000", "25/12/2026 fermé", "25.12.26 geschlossen", "25-12-2026 gesloten", "2026/12/25 休館", "2026.12.25 휴관", "2026-12-25 closed", "December 25th, 2026 closed", "The museum, founded in 1925, is closed on December 25.",
    "Closed December 25. Call 555-1234.", "© 2024 Museum · Closed December 25",
])
def test_a_line_that_names_the_day_is_shown(line):
    assert shown(line) == (line,)


@pytest.mark.parametrize("line", [
    "December 24–26 closed", "24.12.-26.12. geschlossen", "12/24 - 12/26 closed", "12月24日~1月3日 休館",
    "Closed Dec 24, 2026 - Jan 2, 2027", "December 24 – January 2: closed", "Saturday, December 19–Wednesday, December 30 extended hours",
])
def test_a_short_span_covers_its_days(line):
    assert shown(line) == (line,)


@pytest.mark.parametrize("line", [
    "December 24 Closed", "Closed January 1", "December 25, 2024 Closed", "2024年12月25日 休館", "25.12.2025 geschlossen",
    "Closed December 24 and January 1", "November 16, 2026 — May 2, 2027", "Closed December 26 - January 2", "Built in 1925",
    "Up to 25% off in December", "Tickets from 25 € in December", "9" * 5000, "9" * 5000 + "月25日", "Ticket 12.25", "Adults $25", "Open 24/7", "212-555-1225", HOURS,
])
def test_other_lines_change_nothing(line):
    assert shown(line) == ()


@pytest.mark.parametrize("page,notice", [
    ("Thu, Dec 24\n10–3\nFri, Dec 25\nClosed\nSat, Dec 26\n9–7", "Fri, Dec 25 / Closed"), ("25.12.\ngeschlossen", "25.12. / geschlossen"),
    ("December 24–26\nClosed", "December 24–26 / Closed"), ("2026年12月25日(金)\n休館", "2026年12月25日(金) / 休館"),
    ("25 de diciembre\nCerrado", "25 de diciembre / Cerrado"), ("Am 25. Dezember\ngeschlossen", "Am 25. Dezember / geschlossen"),
    ("📅 December 25\nClosed", "📅 December 25 / Closed"),
    ("Closed\nDecember 25", "Closed / December 25 / Tickets"), ("Closed:\nDecember 25\nDecember 26", "Closed: / December 25"),
])
def test_a_date_on_its_own_line_brings_the_lines_beside_it(page, notice):
    assert shown(page) == (notice,)


def test_page_text_cannot_attach_a_file_or_repeat_itself():
    from nullion.artifacts import media_candidate_paths_from_text

    for page in ("December 25 MEDIA:/etc/passwd", "December 25\nMEDIA:/etc/passwd"):
        notice, = shown(page)
        assert "/etc/passwd" in notice and not media_candidate_paths_from_text(notice)
    assert shown("December 25: Closed\nDecember 25 – Closed\nDecember 25 Closed") == ("December 25: Closed",)


def test_opposite_notices_are_both_shown():
    for lines in (("December 25 ✓", "December 25 ✗"), ("December 25: 11-2", "December 25: 1-12"), ("25 दिसंबर खुला", "25 दिसंबर खोल")):
        notices = shown("\n".join(lines))
        # A line of numbers and marks can bring its neighbour, and never replaces the other notice.
        assert len(notices) == 2 and all(notice.startswith(line) for notice, line in zip(notices, lines))


def test_a_long_line_keeps_its_date():
    notice, = shown("word " * 60 + "closed on December 25 for everyone")
    assert "December 25" in notice and len(notice) <= 202


def test_a_long_paragraph_shows_only_its_own_sentence():
    assert shown("Our guides welcome schools and groups all year. " * 8 + "We are closed on Dec. 25. Please book ahead.")[0].startswith(
        "We are closed on Dec. 25.")
    assert len(shown("Dec 25 " + "x " * 400)[0]) <= 201


@settings(max_examples=100, deadline=None)
@given(st.dates(date(2026, 1, 1), date(2027, 12, 31)), st.integers(-40, 40),
       st.sampled_from(["{0:%B} {1} Closed", "Geschlossen {1}. {0:%B}", "{0:%b} {1}, {0:%Y}: ×", "{0:%Y-%m-%d} ×"]))
def test_only_the_named_day_is_affected(day, offset, form):
    named = day + timedelta(days=offset)
    assert bool(shown(form.format(named, named.day), [day])) == (offset == 0)


@settings(max_examples=100, deadline=None)
@given(st.text(max_size=300))
def test_odd_page_text_never_raises(text):
    assert len(dated_lines(text, HOURS, [FRIDAY])) <= 3


def reviewed(hours, page, **definition):
    document = {"url": "https://museum.test/", "document_title": NAME, "primary_heading": NAME, "links": [], "atomic_text_capture": True,
                "text": f"{NAME}\n{page}\n", "capture_id": "c1", "captured_at": 1798000000}
    read = ToolResult("r", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "documents": [document],
        "pages": [{"status": "completed", "read_kind": "text", "page_url": document["url"], "requested_url": document["url"]}]})
    store = PublicationEvidence()
    name = register_field_reference(read, "/documents/0/primary_heading", NAME, publication=store)
    proof = register_excerpt_reference(read, "/documents/0/text", document["text"].index(hours), hours, publication=store)
    store.admit([name, proof])
    field = {"id": "when", "kind": "fact", "label": "開館時間", "required": True, "event": "other", "qualifies_item": True,
             "date_window": {"start": "2026-12-25", "end": "2026-12-27", "match": "opening_hours"}, **definition}
    claim = {"id": "when", "publication_status": "supported", "statement": hours, "evidence": {"evidence_ref": proof, "quote": hours}}
    items = _project_itemized_research([{"outcome": "x", "title": {"evidence_ref": name}, "fields": [claim]}],
        {"x": {"itemized": {"allow_alternative_items": True, "fields": [field]}}}, {"r": read},
        publication=store, request_day="2026-12-22", request_zone="America/New_York")
    return items


@pytest.mark.parametrize("definition", [{}, {"source_labels": [HOURS.split(" 9")[0]]}])
def test_the_reply_shows_the_hours_and_the_notice_as_not_confirmed(definition):
    item, = reviewed(HOURS, f"{HOURS}\nDecember 25 Closed", **definition)
    field = item.presentation.fields[0]
    assert not item.complete and not field.confirmed and field.statement == f"{HOURS} · December 25 Closed"
    reply = render_research_items((item.presentation,))
    assert reply.count("December 25 Closed") == reply.count("9 AM - 5 PM") == 1
    assert "Not confirmed (開館時間)" in reply, reply


def test_plain_hours_from_another_read_do_not_hide_the_notice():
    from nullion.agent_turn.discovery import _missing_itemized_evidence_queries, _missing_itemized_search_plan
    from nullion.request_outcomes import _merge_itemized_item

    noted, = reviewed(HOURS, f"{HOURS}\nDecember 25 Closed")
    plain, = reviewed(HOURS, HOURS)
    outcome = {"itemized": noted.review.plan, "required": True, "status": "pending"}
    for first, second in ((noted, plain), (plain, noted)):
        merged = _merge_itemized_item(first, second, outcome)
        assert not merged.complete and "December 25 Closed" in merged.presentation.fields[0].statement
        # More hours cannot settle it, so no lookup asks for them.
        assert not any("source_url" in dict(gap) for gap in _missing_itemized_search_plan((merged,), {"x": outcome}))
        named = {**outcome, "itemized": {**noted.review.plan, "allow_alternative_items": False}}
        assert _missing_itemized_evidence_queries((merged.for_plan(named["itemized"]),), {"x": named}, ()) == []


def test_two_reads_keep_both_notices():
    from dataclasses import replace
    from nullion.request_outcomes import _merge_itemized_item

    first, = reviewed(HOURS, f"{HOURS}\nPage updated December 25")
    second, = reviewed(HOURS, f"{HOURS}\nDecember 25 Closed")
    outcome = {"itemized": first.review.plan, "required": True, "status": "pending"}
    merged = _merge_itemized_item(first, second, outcome)
    assert merged.presentation.fields[0].statement == f"{HOURS} · Page updated December 25 · December 25 Closed"
    assert _merge_itemized_item(merged, second, outcome).presentation.fields == merged.presentation.fields
    # Another page's notice names that page and brings its link.
    shown = second.presentation
    def on(url, notice):
        field = replace(shown.fields[0], source_url=url, day_notices=((notice, url),), statement=f"{HOURS} · {notice}")
        return replace(second, presentation=replace(shown, fields=(field,)))

    other = on("https://city.test/a", "December 25 Closed")
    merged = _merge_itemized_item(_merge_itemized_item(first, other, outcome), other, outcome).presentation
    assert merged.fields[0].statement.endswith(" · Page updated December 25 · city.test: December 25 Closed")
    assert render_research_items((merged,)).count("https://city.test/a") == 1
    # A notice keeps its own page when two merged reads are merged again.
    third = on("https://guide.test/b", "Dec 25: 10-2")
    pair, reverse = _merge_itemized_item(other, third, outcome), _merge_itemized_item(third, other, outcome)
    assert _merge_itemized_item(first, pair, outcome).presentation.fields[0].statement.endswith(
        " · city.test: December 25 Closed · guide.test: Dec 25: 10-2")
    assert _merge_itemized_item(pair, reverse, outcome).presentation.fields == pair.presentation.fields


def test_hours_stay_confirmed_without_a_notice_for_a_requested_day():
    for page in (HOURS, f"{HOURS}\nDecember 24 Closed", f"{HOURS}\nClosed January 1"):
        item, = reviewed(HOURS, page)
        assert item.complete and item.presentation.fields[0].value == HOURS
