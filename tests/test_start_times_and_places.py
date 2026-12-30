"""A confirmed start keeps its time and place, also for a period that runs past midnight."""
from datetime import date

import pytest
from hypothesis import given, settings, strategies as st

from nullion.research_presentation import render_research_items
from tests.test_page_answer import SITE, answer, item, page, plan, read, when


@pytest.fixture(autouse=True)
def numeric_dates(monkeypatch):
    """A date in words depends on today. These tests are about what stands beside it."""
    from nullion import preferences
    monkeypatch.setattr(preferences, "format_readable_date", lambda day, date_format, *, today: day.isoformat())

NIGHT = {"start_time": "18:00", "end_time": "04:00", "timezone": "America/New_York"}


def night(day="2026-12-26"):
    end = date.fromisoformat(day)
    return when(day, end.replace(day=end.day + 1).isoformat(), match="overlap", **NIGHT)


def start(name, text, quote, at, listing, links=(), spec=None):
    row = item(name, ("day", text, "P1", quote, at))
    found, = answer(plan(spec or night()), [row], read(page(listing, links=links)))
    return found


@pytest.mark.parametrize(("text", "quote", "shown"), [
    ("10 p.m. at Mood Ring in Brooklyn.", "Dec 26, 10 PM, Mood Ring, Brooklyn", "2026-12-26 · 10 p.m. at Mood Ring in Brooklyn"),
    ("Im Kesselhaus Berlin.", "Dec 26, 22:00, Kesselhaus Berlin", "2026-12-26, 10:00 PM · Im Kesselhaus Berlin"),
    ("渋谷クラブで22:00開演", "Dec 26 22:00 渋谷クラブ", "2026-12-26 · 渋谷クラブで22:00開演"),
    ("Starts tomorrow at 10 PM.", "Tomorrow, Dec 26, 10 PM", "2026-12-26, 10:00 PM"),
    ("Saturday, December 26, 10 PM.", "Saturday, December 26, 10 PM", "2026-12-26, 10:00 PM")])
@pytest.mark.parametrize("match", ["overlap", "schedule"])
def test_time_and_place_stand_beside_the_day(text, quote, shown, match):
    spec = night() if match == "overlap" else when("2026-12-26", "2026-12-26", match="schedule")
    found = start("Lichterfest", text, quote, "2026-12-26T22:00", f"Lichterfest\n{quote}", spec=spec)
    assert found.eligible
    assert f"**Datum:** {shown}" in render_research_items((found.presentation,))


def test_a_time_the_page_does_not_give_is_not_shown():
    found = start("Lichterfest", "9 PM at Mood Ring.", "Dec 26, Mood Ring", "2026-12-26T21:00", "Lichterfest\nDec 26, Mood Ring")
    reply = render_research_items((found.presentation,))
    assert found.eligible and "9" not in reply and "2026-12-26" in reply


def test_a_party_after_the_requested_night_is_outside():
    found = start("Lichterfest", "10 PM at Mood Ring.", "Dec 27, 10 PM, Mood Ring", "2026-12-27T22:00", "Lichterfest\nDec 27, 10 PM, Mood Ring")
    assert not found.eligible


LISTING = "TOMORROW DEC 26\nTHROUGH JAN 03\nWinterzirkus\nALTES THEATER 2:00PM\nLichterfest\nMOOD RING 10:00PM $15"


@pytest.mark.parametrize(("address", "label", "at", "kept"), [
    ("events/2026/12/26/lichterfest", "Presented by Mood Ring. Lichterfest", "2026-12-26T22:00", True),
    ("events/2026-12-26-lichterfest", "Lichterfest", "2026-12-26T22:00", True),
    ("events/2026/12/27/lichterfest", "Lichterfest", "2026-12-26T22:00", False),
    ("events/2026/12/26/winterzirkus", "Winterzirkus", "2026-12-26T22:00", False),
    # Without a start time in the quote the address alone proves nothing. It can be the day of an article.
    ("events/2026/12/26/lichterfest", "Lichterfest", "2026-12-26", False),
    ("events/2026/12/26/lichterfest", "Lichterfest", "2026-12-26T21:00", False)])
def test_the_items_own_link_gives_the_day_on_a_list(address, label, at, kept):
    found = start("Lichterfest", "10 PM at Mood Ring.", "Lichterfest MOOD RING 10:00PM", at, LISTING, links=[(SITE + address, label)])
    assert found.eligible is kept


@settings(max_examples=40, deadline=None)
@given(st.integers(18, 23), st.sampled_from([0, 15, 30, 45]), st.sampled_from(["Mood Ring", "Kesselhaus", "Théâtre Lumière", "新宿ピカデリー"]))
def test_every_confirmed_start_and_place_reaches_the_reader(hour, minute, place):
    clock = f"{hour}:{minute:02}"
    found = start("Lichterfest", f"{clock}, {place}", f"Dec 26, {clock}, {place}", f"2026-12-26T{clock}", f"Lichterfest\nDec 26, {clock}, {place}")
    reply = render_research_items((found.presentation,))
    assert found.eligible and clock in reply and place in reply


@pytest.mark.parametrize("match", ["overlap", "schedule"])
@pytest.mark.parametrize(("text", "quote", "at", "shown"), [
    ("Mood Ring, 1260 Myrtle Ave", "Dec 26, 10 PM, Mood Ring, 1260 Myrtle Ave", "2026-12-26T22:00", "2026-12-26, 10:00 PM · Mood Ring, 1260 Myrtle Ave"),
    ("Mood Ring, 21+", "Dec 26, 10 PM, Mood Ring, 21+", "2026-12-26T22:00", "2026-12-26, 10:00 PM · Mood Ring, 21+"),
    ("Doors 9 PM at Mood Ring", "Dec 26, Doors 9 PM, show 10 PM, Mood Ring", "2026-12-26T22:00", "2026-12-26, 10:00 PM · Doors 9 PM at Mood Ring"),
    ("10 AM at Mood Ring", "Dec 26, 10 PM, Mood Ring", "2026-12-26T10:00",
     "2026-12-26 · “Dec 26, 10 PM, Mood Ring” (I couldn’t confirm this on the page)")])
def test_a_number_beside_the_place_does_not_cost_the_time(text, quote, at, shown, match):
    spec = night() if match == "overlap" else when("2026-12-26", "2026-12-26", match="schedule")
    reply = render_research_items((start("Lichterfest", text, quote, at, f"Lichterfest\n{quote}", spec=spec).presentation,))
    line = next(line for line in reply.splitlines() if "Datum" in line)
    assert line.startswith(f"- **Datum:** {shown}") and ("10 AM" in line) is False
    assert line == f"- **Datum:** {shown}" or match == "schedule" and "Start time not listed" in line


@pytest.mark.parametrize("quote", ["Dec 31, 10 PM, Lichterfest", "Thursday 10 PM Lichterfest"])
def test_the_address_never_overrules_the_quote(quote):
    listing = f"NEWS\nTHROUGH JAN 03\nWinterzirkus\n{quote}"
    found = start("Lichterfest", "10 PM", quote, "2026-12-26T22:00", listing, links=[(SITE + "2026/12/26/lichterfest", "Lichterfest")])
    assert not found.eligible


def test_an_event_on_two_days_is_not_settled_by_one_address():
    listing = "SATURDAY DEC 26\nLichterfest\nMOOD RING 8:00PM\nSUNDAY DEC 27\nLichterfest\nMOOD RING 10:00PM"
    links = [(SITE + "2026/12/26/lichterfest", "Lichterfest"), (SITE + "2026/12/27/lichterfest", "Lichterfest")]
    assert not start("Lichterfest", "10 PM", "MOOD RING 10:00PM", "2026-12-26T22:00", listing, links=links).eligible


def evening(text, quote, start_at, end_at, spec=None):
    row = item("Lichterfest", ("day", text, "P1", quote, start_at, end_at))
    found, = answer(plan(spec or night()), [row], read(page(f"Lichterfest\n{quote}")))
    return found, next((line for line in render_research_items((found.presentation,)).splitlines() if "Datum" in line), "")
