"""A listing that dates its own records decides what is worth opening and showing."""
from datetime import date, timedelta

import pytest
from hypothesis import given, settings, strategies as st

from nullion.research_evidence_nodes import dated_listing_records, dated_record_links, dated_record_sections

START, END = date(2026, 12, 3), date(2026, 12, 24)
WINDOW = [{"start": START.isoformat(), "end": END.isoformat()}]
NAMES = ["14TH", "光の庭", "Éclats: la suite", "وثائقي", "A B"]


def listing(rows, *, linked=True, headings=()):
    text = "作品\t日付\t場所\n" + "".join(f"{name}\t{day}\t館\n" for name, day in rows)
    return {"url": "https://list.test/new", "table_text": text,
            "table_headers": [{"offset": 0, "columns": ["作品", "日付", "場所"]}],
            "links": [{"url": f"https://list.test/new#{i}", "text": name,
                       **({"table_row": str(i), "table_cell": "0"} if linked else {})}
                      for i, (name, _) in enumerate(rows)],
            "section_records": [{"title": title, "detail": "説明"} for title in headings]}


@settings(deadline=None)
@given(st.lists(st.integers(-40, 40), min_size=1, max_size=5), st.booleans())
def test_only_rows_dated_inside_the_window_are_named(offsets, linked):
    rows = [(name, (END + timedelta(days=offset)).isoformat()) for name, offset in zip(NAMES, offsets)]
    expected = tuple(name for name, day in rows if START <= date.fromisoformat(day) <= END)
    records = dated_listing_records(listing(rows, linked=linked), WINDOW)
    assert tuple(records) == expected
    # The same words elsewhere on the page still lead to the record.
    assert all(len(links) == 1 for links in records.values())
    assert dated_listing_records(listing(rows, linked=linked), []) == {}


def test_a_yearless_day_is_read_against_the_window():
    assert dated_listing_records(listing([("14TH", "Fri 4 Dec"), ("光の庭", "Tue 24 Nov")]), WINDOW) == {"14TH": {0}}


@pytest.mark.parametrize("cell", ["8.8", "12/8", "3 episodes", "95", "Season 4"])
def test_a_rating_or_count_is_not_a_day(cell):
    assert dated_listing_records(listing([("14TH", cell)]), WINDOW) == {}


@pytest.mark.parametrize("match", ["schedule", "opening_hours"])
def test_calendar_windows_keep_their_own_evidence(match):
    assert dated_listing_records(listing([("14TH", "2026-12-04")]), [{**WINDOW[0], "match": match}]) == {}


def test_a_records_links_come_from_its_own_row_and_section():
    doc = listing([("14TH", "2026-12-04"), ("光の庭", "2026-11-24")], headings=("14TH: Netflix", "光の庭: 館"))
    doc["links"] += [{"url": "https://watch.test/14", "text": "Watch"}, {"url": "https://old.test/", "text": "14TH hour"}]
    doc["section_records"][0]["listing_link_indices"] = [2]
    records, links = dated_record_links(doc, WINDOW)
    assert tuple(records) == ("14TH",) and links == {0, 2}


def test_a_long_listing_is_indexed_quickly():
    import time
    from nullion.research_dates import parse_research_date

    parse_research_date.cache_clear()
    rows = [(f"Film {n}", (START + timedelta(days=n % 40 - 9)).strftime("%a %d %b")) for n in range(200)]
    doc = listing(rows)
    for n in range(200):
        doc["table_text"] = doc["table_text"].replace("\t館\n", f"\tSeason {n % 28 + 1}, {n + 10} min\n", 1)
    started = time.perf_counter()
    assert len(dated_listing_records(doc, WINDOW)) == 110
    # Reading every cell of a table this size took over 14 seconds.
    assert time.perf_counter() - started < 5


def test_sections_belong_to_a_whole_record_name():
    doc = listing([("14TH", "2026-12-04"), ("光の庭", "2026-11-24")],
                  headings=("14TH: Netflix", "14THX: Netflix", "About 14TH", "光の庭: 館", "14TH"))
    assert dated_record_sections(doc, WINDOW) == (0, 4)


@pytest.mark.parametrize("name", ["NULLION_MESSAGING_INTERACTIVE_FAST_MODEL", "NULLION_WEB_INTERACTIVE_FAST_MODEL"])
def test_a_leftover_setting_never_replaces_the_saved_model(monkeypatch, name):
    from dataclasses import dataclass
    from nullion.chat_operator import _model_client_with_interactive_fast_profile

    @dataclass
    class Client:
        model: str = "saved"
        reasoning_effort: str = "medium"

    monkeypatch.setenv(name, "other")
    monkeypatch.setenv("NULLION_WEB_INTERACTIVE_FAST_REASONING_EFFORT", "low")
    client = _model_client_with_interactive_fast_profile(Client())
    assert (client.model, client.reasoning_effort) == ("saved", "low")


def test_a_row_without_any_link_is_still_a_dated_record():
    doc = {**listing([("14TH", "Dec 4"), ("光の庭", "Nov 24")], linked=False), "links": []}
    assert dated_listing_records(doc, WINDOW) == {"14TH": frozenset()}
    # The day can come before the name.
    doc["table_text"] = "日付\t作品\nDec 4\t14TH\n"
    doc["table_headers"] = [{"offset": 0, "columns": ["日付", "作品"]}]
    assert dated_listing_records(doc, WINDOW) == {"14TH": frozenset()}


def test_a_section_headed_by_a_day_inside_the_window_is_dated():
    doc = {"url": "https://list.test/", "section_records": [
        {"title": title, "detail": "14TH (2026) - 記録"} for title in (
            "Friday, December 18, 2026", "Friday, November 20, 2026", "Critics Groups", "2026年12月19日")]}
    assert dated_record_sections(doc, WINDOW) == (0, 3)
    assert dated_record_sections(doc, []) == ()


def test_a_repeated_service_name_is_not_the_record():
    doc = {"url": "https://list.test/", "links": [], "table_headers": [{"offset": 0, "columns": ["館", "日付", "作品"]}],
           "table_text": "館\t日付\t作品\nNetflix\tDec 10\tDune\nNetflix\tDec 11\t光の庭\n"}
    assert tuple(dated_listing_records(doc, WINDOW)) == ("Dune", "光の庭")


def test_a_weekday_is_not_the_record():
    doc = {"url": "https://list.test/", "links": [], "table_headers": [{"offset": 0, "columns": ["Day", "Date", "Film"]}],
           "table_text": "Day\tDate\tFilm\nFri\tDec 4\tDune\nSat\tDec 5\tAlien\nSun\tDec 6\tHeat\n"}
    assert tuple(dated_listing_records(doc, WINDOW)) == ("Dune", "Alien", "Heat")


def test_numbered_headings_are_not_read_as_days_one_by_one():
    import time
    from nullion.research_dates import parse_research_date

    parse_research_date.cache_clear()
    doc = {"section_records": [{"title": f"Season {n} episode {n % 28 + 1}", "detail": ""} for n in range(200)]
           + [{"title": "Friday, December 18, 2026", "detail": ""}]}
    started = time.perf_counter()
    assert dated_record_sections(doc, WINDOW) == (200,)
    assert time.perf_counter() - started < 2


def test_a_covered_request_names_its_records_for_links_on_other_pages():
    from collections import Counter
    from types import SimpleNamespace
    from nullion.agent_turn.discovery import _dated_listing_coverage
    from nullion.evidence_alignment import title_key

    fields = [{"id": "day", "date_window": WINDOW[0]}, {"id": "watch", "kind": "source_link"}]
    workflow = SimpleNamespace(outcomes={"films": {"itemized": {"fields": fields}}})
    doc = {**listing([("Film A", "Dec 4"), ("Film B", "Dec 5"), ("Film C", "Nov 6")], linked=False), "links": []}
    receipt = SimpleNamespace(invocation_id="r", output={"documents": [doc]})
    covered, own, names = _dated_listing_coverage([receipt], workflow, Counter(films=2))
    assert covered and not own and names == {title_key("Film A"), title_key("Film B")}
    assert not _dated_listing_coverage([receipt], workflow, Counter(films=3))[0]
