"""A date without a year counts only when it agrees with a date that the item's own page declares."""
import asyncio
from datetime import date, datetime, time, timedelta
import json
from time import perf_counter
from zoneinfo import ZoneInfo

import pytest
from hypothesis import given, settings, strategies as st

from nullion.plugins.browser_plugin.browser_reads import _structured_page_evidence
from nullion.plugins.browser_plugin.page_metadata import captured_page_evidence, followed_page_event
from nullion.page_answer import PageEvidence, answer_items
from nullion.request_outcomes import register_excerpt_reference, register_field_reference
from nullion.research_dates import schedule_starts
from nullion.research_page_dates import PageClock, event_start, published_day
from nullion.retained_work_context import inspect_retained
from nullion.tools import ToolResult

ZONE = ZoneInfo("America/New_York")
READ = datetime(2026, 12, 22, 18, 0, tzinfo=ZONE)
NAME = "公演"
EVENT = "2026-12-24T19:00:00-05:00"


def page(text="", *, titles=(NAME,), captured=READ, event=None, published=None, zone=ZONE, **extra):
    metadata = [{"label": "Event date", "value": event}] if event else []
    output = {"documents": [{"document_title": titles[0], "primary_heading": titles[-1], "text": text,
                             "captured_at": captured and captured.timestamp(), "structured_metadata": metadata,
                             "article_published_at": published, **extra}]}
    return PageClock.read(output, "/documents/0/text", zone, NAME)


def readings(quote, clock):
    return [value for value in (event_start(quote, clock), published_day(quote, clock)) if value]


# The page's own event

@pytest.mark.parametrize("quote", [
    "Thursday, December 24 · 7 PM - 10 PM", "Dec 24 7 PM EST", "Dec 24 @ 7:00 pm", "Thu, 24 Dec 2026 • 7:00 PM to 9:00 PM (GMT-05:00)",
    "24 de diciembre, 19:00", "24. Dezember um 19:00", "24 décembre à 19:00", "12月24日 19:00", "24 декабря 19:00",
    "24 December\n19:00–23:00 · America/New_York", "Dec 24 7–9 PM",
])
def test_a_quote_that_shows_the_events_own_start_is_confirmed(quote):
    assert event_start(quote, page(event=EVENT)) == datetime.fromisoformat(EVENT)


@pytest.mark.parametrize("quote", [
    "Dec 24 6 PM", "Dec 24 7 PM PST", "Dec 24 7 PM Pacific Time", "Dec 25 7 PM", "Fri, Dec 24 7 PM", "Dec 24, 2025 7 PM", "7 PM",
    "Dec 24 7:00", "Sales end Dec 24 7 PM", "Hasta el 24 de diciembre 19:00", "Dec 21 – Dec 24 7 PM", "Screen 4 Dec 24 7 PM",
    "Dec 24 doors 7 PM", "Dec 24 7 PM doors", "Today 7 PM", "Tomorrow 7 PM", "Dec 24 7 PM (GMT-08:00)",
])
def test_a_quote_that_shows_anything_else_is_not(quote):
    assert event_start(quote, page(event=EVENT)) is None


def test_a_relative_day_is_the_events_day_only_when_it_was_read_then():
    assert event_start("Today • 7 PM", page(event=EVENT, captured=READ + timedelta(days=2))) == datetime.fromisoformat(EVENT)
    assert event_start("Tomorrow • 7 PM", page(event=EVENT, captured=READ + timedelta(days=1))) == datetime.fromisoformat(EVENT)


def test_only_the_items_own_page_with_one_event_can_confirm():
    quote = "Dec 24 7 PM"
    assert event_start(quote, page()) is None
    assert event_start(quote, page(event=EVENT, titles=("別の催し",))) is None
    assert event_start(quote, page(event=EVENT, publisher_collection=True)) is None
    assert event_start(quote, page(event=EVENT, structured_event_records=[{"title": NAME}, {"title": "別"}])) is None
    assert event_start(quote, page(event="soon")) is None


@pytest.mark.parametrize("quote,event", [
    ("Dec 25 7 PM", "2026-12-25T00:00:00Z"), ("Dec 25 10 PM", "2026-12-24T22:00:00-08:00"), ("Dec 25", "2026-12-25T00:00:00Z"),
    ("Dec 25", "2026-12-24T22:00:00-08:00"), ("Dec 24 7 PM", "0001-01-01T00:00:00Z"), ("Dec 24 7 PM", "9999-12-31T23:59:59-05:00"),
    # Another showing can start at the clock that this one has in the reader's zone.
    ("Dec 24 7 PM", "2026-12-24T16:00:00-08:00"),
    # Some pages mark a local time as UTC.
    ("Dec 24 7 PM", "2026-12-24T19:00:00Z"), ("Dec 24 7 PM", "2026-12-25T00:00:00Z"), ("Dec 24", "2026-12-24T19:00:00Z"),
])
def test_the_day_and_the_clock_must_match_in_one_shown_zone(quote, event):
    assert event_start(quote, page(event=event)) is None


@pytest.mark.parametrize("quote,event", [
    ("Dec 24 7 PM EST", "2026-12-25T00:00:00Z"), ("Dec 24 7 PM ET", "2026-12-24T16:00:00-08:00"),
    ("Dec 24 4 PM", "2026-12-24T16:00:00-08:00"), ("Dec 24 4 PM (GMT-08:00)", "2026-12-24T16:00:00-08:00"),
])
def test_the_shown_day_is_the_day_of_the_matching_zone(quote, event):
    start = event_start(quote, page(event=event))
    assert start == datetime.fromisoformat(event) and start.date() == date(2026, 12, 24)


@settings(max_examples=100, deadline=None)
@given(st.datetimes(datetime(2026, 1, 1), datetime(2027, 12, 31)), st.datetimes(datetime(2026, 1, 1), datetime(2027, 12, 31)))
def test_an_event_reading_is_always_the_structured_start(shown, real):
    shown, real = shown.replace(second=0, microsecond=0), real.replace(second=0, microsecond=0)
    quote = f"{shown:%A}, {shown:%B} {shown.day} · {shown:%I:%M %p}"
    found = event_start(quote, page(event=real.isoformat()))
    same = (shown.month, shown.day, shown.weekday(), shown.time()) == (real.month, real.day, real.weekday(), real.time())
    assert found == (real if same else None)
    assert event_start(f"{real:%B} {real.day} · {real:%I:%M %p}", page(event=real.isoformat())) == real


# The event that a followed link's page declares at its address without the query

PLAIN = "https://venue.test/e/1"


def followed(page_url, *rows):
    entities = [{"@context": "https://schema.org", "@type": "SocialEvent", "name": NAME, "url": PLAIN, "startDate": EVENT, **row}
                for row in rows]
    markup = [f'<script type="application/ld+json">{json.dumps(entity)}</script>' for entity in entities]
    # It is never a fact of the page, which a claim could cite without a comparison.
    assert not any(row["label"] == "Event date" for row in captured_page_evidence(markup, page_url)[0])
    return followed_page_event(markup, page_url)


@pytest.mark.parametrize("query", ["?aff=search", "?utm_source=a&utm_medium=b", "?aff=search#tickets"])
def test_a_followed_links_query_does_not_hide_the_pages_event(query):
    assert followed(PLAIN + query, {}) == {"start": EVENT, "name": NAME}


@pytest.mark.parametrize("page_url,rows", [
    (f"{PLAIN}?a=1", ({"url": f"{PLAIN}?a=2"},)), (f"{PLAIN}?a=1", ({"url": "https://venue.test/e/2"},)),
    (f"{PLAIN}?a=1", ({"url": None},)), (f"{PLAIN}?a=1", ({"@type": "Product"},)), (f"{PLAIN}?a=1", ({"name": None},)),
    (f"{PLAIN}?a=1", ({}, {"startDate": "2026-12-25T19:00:00-05:00"})), (f"{PLAIN}?a=1", ({}, {"name": "別の催し"})),
])
def test_another_address_a_second_showing_or_no_name_gives_no_event(page_url, rows):
    assert followed(page_url, *rows) is None


def test_an_event_at_the_exact_address_leaves_nothing_to_add():
    exact = f"{PLAIN}?a=1"
    markup = [f'<script type="application/ld+json">{json.dumps({"@type": "Event", "name": NAME, "url": url, "startDate": EVENT})}</script>'
              for url in (PLAIN, exact)]
    assert followed_page_event(markup, exact) is None


QUOTE = "Thursday, December 24 • 7 PM - 10 PM"
DAY = {"start": "2026-12-24", "end": "2026-12-24"}


@pytest.mark.parametrize("change,confirmed", [
    ({}, True),
    ({"followed_event": {"start": "2020-12-24T19:00:00-05:00", "name": NAME}}, False),
    ({"followed_event": {"start": "2025-12-24T19:00:00-05:00", "name": NAME}}, False),
    # The quote gives the day itself. Another day or name at the plain address takes nothing away.
    ({"followed_event": {"start": "2026-12-26T19:00:00-05:00", "name": NAME}}, True),
    ({"followed_event": {"start": EVENT, "name": "別の催し"}}, True), ({"followed_event": {"start": EVENT}}, True),
    ({"url": f"{PLAIN}?year=2020"}, False), ({"title": f"{NAME} 2020"}, False), ({"title": f"{NAME} 2026"}, True),
    ({"publisher_collection": True}, True),
])
def test_a_followed_event_of_another_year_never_confirms_the_day(change, confirmed):
    shown = reviewed(QUOTE, **{"window": DAY, "event": "schedule", "followed_event": {"start": EVENT, "name": NAME}, **change})
    assert any(done for done, _ in shown) is confirmed


@pytest.mark.parametrize("key,value", [("followed_event/start", EVENT), ("followed_event/name", NAME)])
def test_a_followed_event_is_never_issued_as_evidence(key, value):
    document = {"url": f"{PLAIN}?a=1", "document_title": NAME, "text": "本文", "atomic_text_capture": True,
                "followed_event": {"start": EVENT, "name": NAME}}
    read = ToolResult("r", "browser_read_pages", "completed", {"result_kind": "browser_page_collection", "documents": [document]})
    assert register_field_reference(read, f"/documents/0/{key}", value) is None
    assert register_excerpt_reference(read, f"/documents/0/{key}", 0, value) is None
    for pointer in ("/documents/0", f"/documents/0/{key}"):
        inspect_retained({"requests": [{"invocation_id": "r", "json_pointer": pointer, "length": 6000}]}, [read],
                         source_completed=lambda _: True)
    issued = (read.response_requirements or {}).get("_citable_source_excerpts", {})
    assert not any("followed_event" in locator["pointer"] for locator in issued.values())


def test_the_capture_keeps_a_followed_event_apart_from_the_pages_facts():
    markup = [f'<script type="application/ld+json">{json.dumps({"@type": "Event", "name": NAME, "url": PLAIN, "startDate": EVENT})}</script>']
    url = f"{PLAIN}?aff=search"
    kept = asyncio.run(_structured_page_evidence({"url": url, "metadata_markup": markup, "document_title": NAME}, url))
    assert kept["followed_event"] == {"start": EVENT, "name": NAME}
    assert not any(row["label"] == "Event date" for row in kept.get("structured_metadata", ()))


# The page's own publication date

@pytest.mark.parametrize("quote", [
    "2 hours ago", "1 HR 27 MIN AGO", "hace 2 horas", "vor 3 Stunden", "il y a 2 heures", "3時間前", "2 часа назад", "December 22", "22 de diciembre",
])
def test_a_publication_quote_must_agree_with_the_structured_date(quote):
    assert published_day(quote, page(published="2026-12-22T10:00:00-05:00")) == date(2026, 12, 22)
    for clock in (page(), page(published="2025-12-01"), page(published="2026-12-20"), page(published="0001-01-01"),
                  page(published="2026-12-22", titles=("別の記事",))):
        assert published_day(quote, clock) is None


@pytest.mark.parametrize("quote", [
    "4 min read", "4 min", "1 day delivery", "2 hours", "in 2 hours", "UPDATED 28 MIN AGO", "Today 9:00 AM ET", "today 7:00 PM ET",
    "Yesterday at 5:00 PM", "Yesterday, 11:30 PM", "ayer 17:00", "gestern um 17:00", "Last reply 2 hours ago",
])
def test_a_duration_or_a_clock_is_not_an_age(quote):
    assert published_day(quote, page(published="2026-12-22")) is None


@pytest.mark.parametrize("published", ["2026-12-23T02:00:00Z", "2026-12-23T08:00:00+09:00", "2026-12-22T23:30:00-08:00"])
def test_a_day_that_differs_between_the_article_and_the_reader_stays_open(published):
    for quote in ("Dec 22", "Dec 23"):
        assert published_day(quote, page(published=published)) is None


def test_an_age_uses_the_readers_day():
    late = READ.replace(hour=23)
    assert published_day("2 hours ago", page(published="2026-12-23T02:00:00Z", captured=late)) == date(2026, 12, 22)
    assert published_day("2 hours ago", page(published="2026-12-20T21:00:00Z")) is None
    # A date stamped as midnight UTC is the evening before in New York.
    for quote in ("3 days ago", "4 days ago"):
        assert published_day(quote, page(published="2026-12-20T00:00:00Z")) is None


@pytest.mark.parametrize("above", ["", "Related\nBlue Lake opens\n", "Forum\nLast reply\n", "Updated\n", "By\nAna Ruiz\n"])
def test_a_place_on_the_page_never_makes_an_age_the_publication_date(above):
    assert not readings("2 hours ago", page(f"{NAME}\n{above}2 hours ago\n"))


@pytest.mark.parametrize("quote", ["8/12", "9 listopad", "Dec 9, 11 and 13", "Wednesday 9", "December", "Fri, Dec 9", "12/9/26", "2/30/2026"])
def test_an_unclear_day_agrees_with_nothing(quote):
    assert not readings(quote, page(quote, published="2026-12-09", event="2026-12-09"))


def test_a_numeric_date_only_agrees_with_a_declared_date():
    for published in ("2026-12-01", "2026-01-12"):
        assert published_day("12/1/2026", page(published=published)) == date.fromisoformat(published)
    assert published_day("12/1/2026", page(published="2026-12-02")) is None
    start = "2026-12-01T19:00:00-05:00"
    assert event_start("12/1/2026 7:00 PM", page(event=start)) == datetime.fromisoformat(start)
    # Other dates on the page never settle which number is the month.
    assert not readings("12/1/2026", page("12/1/2026\n12/29/2026\n12/30/2026"))


@settings(max_examples=80, deadline=None)
@given(st.text(max_size=80), st.sampled_from(["Dec 9", "Dec 9 6 PM", "Today 6 PM", "2 hours ago", "12月9日", "12/1/2026"]), st.text(max_size=20))
def test_no_words_near_a_date_can_confirm_it(before, quote, after):
    assert not readings(quote, page(f"{before}{quote}{after}", titles=(NAME, "Program, December 2026")))
    # Odd text never raises. A failure here would lose the whole answer.
    readings(f"{before}{quote}{after}", page(f"{before}{quote}", event=EVENT, published="2026-12-22T10:00:00Z"))


# Capture ownership

def test_a_listing_item_reads_its_own_page():
    stamp = READ.timestamp()
    metadata = [{"label": "Event date", "value": EVENT}]
    output = {"items": [{"title": NAME, "capture_id": "c2", "text": "Dec 24 7 PM"}],
              "pages": [{"capture_id": "c1", "captured_at": stamp, "document_title": NAME, "page_url": "https://a.test/"},
                        {"capture_id": "c2", "captured_at": stamp, "document_title": NAME, "page_url": "https://a.test/",
                         "structured_metadata": metadata}]}
    assert event_start("Dec 24 7 PM", PageClock.read(output, "/items/0/text", ZONE, NAME)) == datetime.fromisoformat(EVENT)
    output["pages"][1]["capture_id"] = "c3"
    assert PageClock.read(output, "/items/0/text", ZONE, NAME) is None


# Through the whole review

def reviewed(quote, *, start="2026-12-24T19:00", window=None, event="release", line=None, label="日時", metadata=(), title=NAME, **page_facts):
    """Read one date, as the writer submits it, through the whole review. A line can hold more than the quote."""
    line = line or quote
    document = {"url": "https://venue.test/e/1", "document_title": title, "primary_heading": NAME, "links": [],
                "atomic_text_capture": True, "text": f"{NAME}\n{line}\n", "capture_id": "c1", "captured_at": READ.timestamp(),
                "structured_metadata": [{"label": key, "value": value} for key, value in metadata], **page_facts}
    read = ToolResult("r", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection", "documents": [document],
        "pages": [{"status": "completed", "read_kind": "text", "page_url": document["url"],
                   "requested_url": document["url"], "captured_at": READ.timestamp()}]})
    field = {"id": "when", "kind": "fact", "label": label, "required": True, "event": event,
             **({"date_window": window, "qualifies_item": True} if window else {"order_by_date": "newest"})}
    items = answer_items(
        [{"outcome": "x", "name": NAME, "links": [], "facts": [
            {"field": "when", "text": quote, "page": "P1", "quote": quote, "start": start, "status": "supported"}]}],
        {"x": {"itemized": {"allow_alternative_items": True, "fields": [field]}}}, {"r": read}, PageEvidence([read]),
        today=date(2026, 12, 22), zone="America/New_York")
    return [(item.complete, item.presentation.fields[0]) for item in items]


def evening(start="16:00", end="23:00"):
    return {"start": "2026-12-24", "end": "2026-12-24", "start_time": start, "end_time": end,
            "timezone": "America/New_York", "match": "schedule"}


@pytest.mark.parametrize("quote,clock", [
    ("Dec 24, 2026 6:00–8:00 PM", "18:00"), ("2026-12-24T19:00-08:00", "19:00"), ("Dec 24, 2026 7:00 PM PST", "19:00"),
    ("24 December 2026, 19:00", "19:00"),
])
def test_a_complete_date_needs_no_other_evidence(quote, clock):
    (complete, field), = reviewed(quote, start=f"2026-12-24T{clock}", window=evening(), event="schedule")
    assert complete and field.occurrence == f"2026-12-24T{clock}"
    assert not any(done for done, _ in reviewed(quote, start=f"2026-12-24T{clock}", window=evening("05:00", "09:00"), event="schedule"))


@settings(max_examples=40, deadline=None)
@given(st.integers(1, 10), st.integers(1, 11), st.sampled_from(["–", " - "]),
       st.sampled_from(["Dec 24, 2026 {}", "December 24, 2026, {}", "Thursday, December 24, 2026 {}"]))
def test_a_start_the_existing_reader_finds_is_never_replaced(first, last, dash, form):
    quote = form.format(f"{first}:00{dash}{last}:00 PM")
    known = schedule_starts(quote, calendar_day=None)
    start = known[0].isoformat(timespec="minutes") if known else "2026-12-24T19:00"
    shown = [field for done, field in reviewed(quote, start=start, window=evening("00:00", "23:59"), event="schedule") if done]
    if known:
        assert [field.occurrence for field in shown] == [start.isoformat(timespec="minutes") for start in known[:1]]


@pytest.mark.parametrize("line,quote", [
    ("Sales end\nDec 24 6 PM", "Dec 24 6 PM"), ("Closes\tDec 24 6 PM", "Dec 24 6 PM"), ("Dec 24 6 PM", "Dec 24 6 PM"),
])
def test_the_review_confirms_a_start_only_from_the_page_itself(line, quote):
    options = {"line": line, "window": evening(), "event": "schedule"}
    assert not any(done for done, _ in reviewed(quote, **options))
    assert not any(done and field.occurrence and "18:00" in field.occurrence
                   for done, field in reviewed(quote, metadata=[("Event date", EVENT)], **options))


MONTH = {"start": "2026-12-01", "end": "2026-12-31"}


@pytest.mark.parametrize("event", ["release", "opening", "publication"])
@pytest.mark.parametrize("line,quote", [
    ("Through Dec 9", None), ("Posted Dec 9", None), ("Closes Dec 9, 2026", None), ("Screen 4 Dec 9", None), ("Dec 9", None),
    ("Through Dec 9", "Dec 9"), ("Hasta el 9 de diciembre", "9 de diciembre"), ("Closes\nDec 9", "Dec 9"), ("Closes\tDec 9", "Dec 9"),
    ("2 hours ago", None), ("Today 9:00 AM ET", None), ("Yesterday at 5:00 PM", None),
])
def test_the_review_never_confirms_a_day_that_the_page_does_not_show(line, quote, event):
    for window in (MONTH, None):
        shown = reviewed(quote or line, line=line, window=window, event=event, title=f"{NAME} | December 2026")
        assert not any(field.source_day for _, field in shown)


def test_the_review_confirms_a_tied_day():
    own = {"article_published_at": "2026-12-22T21:00:00Z"}
    (complete, field), = reviewed("2 hours ago", start="2026-12-22", window=MONTH, event="publication", **own)
    assert complete and field.source_day == date(2026, 12, 22)
    # An article's own date never dates a release, an opening or anything else on it.
    for event in ("release", "opening", "schedule", "other"):
        for window in (MONTH, None):
            assert not any(field.source_day for _, field in reviewed("2 hours ago", start="2026-12-22", window=window, event=event, **own))


@pytest.mark.parametrize("quote", ["Dec 20", "2 days ago"])
def test_a_date_that_the_article_reader_refused_never_returns(quote):
    # The general page data also holds dates of comments, collections and other entities.
    for window in (MONTH, None):
        assert not any(field.source_day for _, field in reviewed(
            quote, window=window, event="publication", metadata=[("Publication date", "2026-12-20")]))


@pytest.mark.parametrize("pointer", ["/documents/0/article_published_at", "/documents/0"])
def test_an_articles_own_date_is_never_issued_as_evidence(pointer):
    value = "2026-12-22T21:00:00Z"
    document = {"url": "https://news.test/1", "document_title": NAME, "text": "本文", "atomic_text_capture": True,
                "publisher_article": True, "article_published_at": value}
    read = ToolResult("r", "browser_read_pages", "completed", {"result_kind": "browser_page_collection", "documents": [document]})
    assert register_field_reference(read, "/documents/0/article_published_at", value) is None
    assert register_excerpt_reference(read, "/documents/0/article_published_at", 0, value) is None
    # Another tool's field with that name stays citable.
    other = ToolResult("w", "connector_read", "completed", {"article_published_at": value})
    assert register_field_reference(other, "/article_published_at", value)
    inspect_retained({"requests": [{"invocation_id": "r", "json_pointer": pointer, "length": 6000}]}, [read],
                     source_completed=lambda _: True)
    issued = (read.response_requirements or {}).get("_citable_source_excerpts", {})
    assert not any("published" in locator["pointer"] for locator in issued.values())


def test_hours_for_a_requested_time_stay_open():
    window = {"start": "2026-12-25", "end": "2026-12-25", "start_time": "17:00", "end_time": "21:00",
              "timezone": "America/New_York", "match": "opening_hours"}
    hours = "Friday 9 AM – 10 PM"
    # The quote cannot show the closed day on the next line.
    assert not any(done for done, _ in reviewed(hours, line=f"{hours}\nDecember 25 Closed", window=window, event="other"))


def test_long_quotes_are_refused_quickly():
    quote = " ".join(f"Program {n} December {n % 28 + 1}" for n in range(200))
    clock, started = page(quote, event=EVENT, published="2026-12-22"), perf_counter()
    assert not readings(quote, clock)
    assert perf_counter() - started < 0.05
