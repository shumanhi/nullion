"""A short weekday label names a day only when the labels beside it settle the language."""
import pytest
from hypothesis import given, settings, strategies as st

from nullion.request_outcomes import register_excerpt_reference, register_field_reference
from nullion.tools import ToolResult

NAME = "市立美術館"
GERMAN = ("Mo", "Di", "Mi", "Do", "Fr", "Sa", "So")


@pytest.mark.parametrize("label", ["Do", "Di", "So", "Ma"])
def test_a_label_that_names_two_days_is_no_day(label):
    assert not regular_open_days(f"{label} 10:00–18:00")


@pytest.mark.parametrize("hours,days", [
    ("Di–So 10:00–18:00", {1, 2, 3, 4, 5, 6}), ("Do–So 10:00–18:00", {3, 4, 5, 6}), ("Sa–So 10:00–18:00", {5, 6}),
    ("Do 10:00-14:00 Lu 9:00-12:00", {6, 0}), ("ma–vr 10:00-17:00", {0, 1, 2, 3, 4}), ("Donnerstag 10:00–18:00", {3}),
    ("domingo 10:00-14:00", {6}), ("土曜日 10:00–18:00", {5}), ("Sunday 10 AM – 5 PM", {6}),
])
def test_the_labels_together_show_the_language(hours, days):
    assert regular_open_days(hours) == days


def test_german_ranges_are_read_right_or_not_at_all():
    unread = set()
    for first in range(7):
        for last in range(7):
            days = regular_open_days(f"{GERMAN[first]}–{GERMAN[last]} 10:00–18:00")
            assert days in ({(first + day) % 7 for day in range((last - first) % 7 + 1)}, set())
            if not days:
                unread.add(f"{GERMAN[first]}–{GERMAN[last]}")
    # In another common language these labels can name other days.
    assert unread <= {"Di–Di", "Di–Sa", "Mi–Mi", "Mi–Do", "Mi–Sa", "Do–Mi", "Do–Do", "Do–Sa", "Sa–Di", "Sa–Mi", "Sa–Do", "So–So"}


@pytest.mark.parametrize("labels", ["Ma–Do", "Ma - Do", "Do–Ma"])
def test_a_missing_abbreviation_is_not_proof_of_another_language(labels):
    """Tuesday to Sunday in Italian, Monday to Thursday in Dutch."""
    assert not regular_open_days(f"{labels} 10:00–18:00")


@pytest.mark.parametrize("label,day", [("Sabato", 5), ("Sam", 5), ("Cmt", 5), ("Dim", 6), ("Thu", 3), ("Tue", 1)])
def test_a_clear_label_stays_clear(label, day):
    assert regular_open_days(f"{label} 10:00–18:00") == {day}


def test_english_rows_with_a_later_thursday_are_read():
    assert regular_open_days("Mon - Wed 9 AM - 5 PM Thu 9 AM - 8 PM Fri - Sun 9 AM - 5 PM") == set(range(7))


@settings(max_examples=60, deadline=None)
@given(st.text(max_size=60))
def test_an_odd_label_never_raises(label):
    regular_open_days(f"{label} 10:00–18:00")


def visited(hours, page):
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
             "date_window": {"start": "2026-12-25", "end": "2026-12-27", "match": "opening_hours"}}
    claim = {"id": "when", "publication_status": "supported", "statement": hours, "evidence": {"evidence_ref": proof, "quote": hours}}
    items = _project_itemized_research([{"outcome": "x", "title": {"evidence_ref": name}, "fields": [claim]}],
        {"x": {"itemized": {"allow_alternative_items": True, "fields": [field]}}}, {"r": read},
        publication=store, request_day="2026-12-22", request_zone="America/New_York")
    return [item.presentation.fields[0].value for item in items if item.complete]


def test_the_review_confirms_only_days_the_labels_settle():
    for hours in ("Do 10:00–18:00", "Di 10:00–18:00"):
        assert visited(hours, hours) == []
    for hours in ("Sonntag 10:00–18:00", "Do–So 10:00–18:00"):
        assert visited(hours, hours) == [hours]
