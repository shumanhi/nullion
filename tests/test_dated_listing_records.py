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


def test_undated_records_give_up_space_first():
    from nullion.retained_work_context import _packet_size, _trim_record_groups

    def row(name):
        return {"title": name, "detail": "x" * 80, "detail_evidence_ref": name}

    dated, other = {"text_windows": [], "section_records": [row("a"), row("b"), row("c")]}, {
        "text_windows": [], "section_records": [row("d"), row("e")]}
    assert _trim_record_groups([dated, other], _packet_size(row("e")), False, {"a", "b", "c"})
    assert len(dated["section_records"]) == 3 and len(other["section_records"]) == 1
    mixed = {"text_windows": [], "section_records": [row("d"), row("e"), row("a")]}
    assert _trim_record_groups([mixed], _packet_size(row("e")), False, {"a"})
    assert [item["title"] for item in mixed["section_records"]] == ["d", "a"]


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


@pytest.mark.parametrize("value, text, expected", [
    ("18 December", "Docuseries | 18 December 2026 | 3 episodes", date(2026, 12, 18)),
    ("December 18", "Out December 18, 2026.", date(2026, 12, 18)),
    ("12月18日", "2026年12月18日公開", date(2026, 12, 18)),
    ("8 December", "Out 18 December 2026", None),
    ("18 December", "Out 19 December 2026. Filmed in 2025.", None),
    ("18 December", "18 December 2026, first shown 18 December 2019", None),
    ("18 December", "18 December, the 2026 awards", None),
    ("3 episodes", "3 episodes 2026", None),
    ("18 December", "Copyright 2025. 18 December on Netflix", None),
    ("18 December", "18 December, 2019 remake", None),
    ("12-18", "2026-12-18", date(2026, 12, 18)),
])
def test_a_quoted_day_takes_its_year_only_from_the_same_day(value, text, expected):
    from nullion.research_dates import completed_day

    assert completed_day(value, text) == expected


@settings(deadline=None)
@given(st.dates(date(2020, 1, 1), date(2030, 12, 31)), st.dates(date(2020, 1, 1), date(2030, 12, 31)))
def test_another_day_in_the_record_never_supplies_the_year(day, other):
    from nullion.research_dates import completed_day

    def show(value):
        return f"{value.day} {value:%B}"

    text = f"{show(other)} {other.year}"
    same = (day.day, day.month) == (other.day, other.month)
    assert completed_day(show(day), text) == (other if same else None)


@pytest.mark.parametrize("heading, text, expected", [
    ("14TH: Netflix, 4 December", "Film | 4 December 2026 | 100 minutes", date(2026, 12, 4)),
    ("光の庭 12月18日", "2026年12月18日公開", date(2026, 12, 18)),
    ("14TH: Netflix", "Film | 4 December 2026", None),
    ("4 December and 11 December", "4 December 2026, 11 December 2026", None),
    ("14TH: Netflix, 4 December", "Film | 5 December 2026", None),
])
def test_a_heading_dates_its_record_only_with_the_records_own_text(heading, text, expected):
    from nullion.research_dates import heading_day

    assert heading_day(heading, text) == expected


@pytest.mark.parametrize("title, detail, claimed, expected", [
    ("Dune, 18 December", "Film | 18 December 2026", "Fri 18 Dec", date(2026, 12, 18)),
    ("Dune, 18 December", "Film | 18 December 2026", "Mon 30 Nov", None),
    ("Dune, 18 December", "Filming began 18 December 2025.", "Fri 18 Dec", None),
    ("Dune", "Leaves the service 18 December 2026", "Fri 18 Dec", None),
])
def test_a_misplaced_citation_uses_the_records_own_day_only_when_they_agree(title, detail, claimed, expected):
    from types import SimpleNamespace
    from nullion.research_evidence_nodes import PublicationEvidence

    native = {"read": SimpleNamespace(output={"documents": [{"section_records": [{"title": title, "detail": detail}]}]})}
    reference = {"invocation_id": "read", "json_pointer": "/documents/0/section_records/0/title", "value": title}
    assert PublicationEvidence.section_day(reference, native, window=WINDOW[0], claimed=claimed) == expected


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


@settings(deadline=None)
@given(st.integers(3, 60), st.data())
def test_dated_rows_are_shown_before_the_rest_of_a_long_table(size, data):
    from nullion.source_context_projection import _table_row_window

    lines = ["作品\t日付\n", *(f"Film {n}\tDec {n % 28 + 1}\n" for n in range(size))]
    text = "".join(lines)
    chosen = data.draw(st.sets(st.integers(1, size), min_size=1, max_size=3))
    offsets = {len("".join(lines[:n])) for n in chosen}
    doc = {"table_text": text, "table_headers": [{"offset": 0, "columns": ["作品", "日付"]}]}
    windows = _table_row_window(doc, "/table_text", 700, preferred=offsets)
    shown = [line for window in windows for line in window["value"].splitlines()]
    assert {lines[n].rstrip() for n in chosen} <= set(shown) and shown[0] == "作品\t日付"
    assert all(text[w["offset"]:w["offset"] + w["length"]] == w["value"] for w in windows)


@pytest.mark.parametrize("page_title, row, day, expected", [
    ("New films December 2026: Netflix", "14TH\tDecember 4", "December 4", date(2026, 12, 4)),
    ("Films de décembre 2026", "14TH\t4 décembre", "4 décembre", date(2026, 12, 4)),
    ("新作 2026年12月", "14TH\tDec 4", "Dec 4", date(2026, 12, 4)),
    ("Neue Filme im Dezember 2026: Netflix", "14TH\t4. Dezember", "4. Dezember", date(2026, 12, 4)),
    ("Top 10 2026 films", "14TH\tOctober 4", "October 4", None),
    ("New films December 2026", "14TH\tNovember 4", "November 4", None),
    ("New films 2026", "14TH\tDecember 4", "December 4", None),
    ("December 2026 and December 2025", "14TH\tDecember 4", "December 4", None),
    ("New films December 2026", "14TH (2019)\tDecember 4", "December 4", None),
    ("New films December 2026", "14TH\tFirst shown December 4", "December 4", None),
])
def test_a_table_day_takes_its_year_only_from_the_page_that_names_its_month(page_title, row, day, expected):
    from types import SimpleNamespace
    from nullion.research_evidence_nodes import PublicationEvidence

    text = f"Title\tDate\nOther\tDecember 9\n{row}\n"
    page = {"url": "https://list.test/", "document_title": page_title, "table_text": text, "atomic_text_capture": True}
    native = {"r": SimpleNamespace(output={"documents": [page]})}

    def ref(value):
        return {"invocation_id": "r", "json_pointer": "/documents/0/table_text",
                "offset": text.index(value, text.index(row)), "value": value}

    title = ref(row.split("\t")[0])
    assert PublicationEvidence().table_day(ref(day), title, native) == expected
    # Another record's row never supplies the day.
    other = {**title, "offset": text.index("Other"), "value": "Other"}
    assert PublicationEvidence().table_day(ref(day), other, native) is None


@pytest.mark.parametrize("posted, confirmed, kept", [
    (date(2026, 11, 11), None, False), (date(2026, 12, 11), None, True),
    (date(2026, 12, 11), date(2026, 12, 11), True), (date(2026, 12, 11), date(2026, 12, 4), False)])
def test_a_posting_date_is_never_shown_as_the_records_own_date(posted, confirmed, kept):
    from dataclasses import dataclass
    from nullion.request_outcomes import _drop_conflicting_event_days

    @dataclass
    class Field:
        value: str | None = None
        source_day: date | None = None
        statement: str | None = None
        source_url: str | None = None

    definitions = [{"id": "day", "event": "release", "date_window": WINDOW[0]},
                   {"id": "rank", "event": "release", "order_by_date": "newest_first"},
                   {"id": "added", "event": "catalog_addition", "order_by_date": "newest_first"},
                   {"id": "leaves", "event": "other", "date_window": WINDOW[0]},
                   {"id": "premiere", "event": "other", "order_by_date": "newest_first"}]
    fields = [Field(source_day=confirmed), Field("shown", posted), Field("shown", posted), Field(),
              Field("shown", date(2026, 5, 1))]
    issues, bindings = {}, {"rank": {}, "premiere": {}}
    _drop_conflicting_event_days(definitions, fields, bindings, issues)
    assert bool(fields[1].value) == ("rank" in bindings) == kept and bool(issues) != kept
    # Two events that only share the name "other" are never compared.
    assert fields[2].value == fields[4].value == "shown" and "premiere" in bindings


def test_a_repeated_service_name_is_not_the_record():
    doc = {"url": "https://list.test/", "links": [], "table_headers": [{"offset": 0, "columns": ["館", "日付", "作品"]}],
           "table_text": "館\t日付\t作品\nNetflix\tDec 10\tDune\nNetflix\tDec 11\t光の庭\n"}
    assert tuple(dated_listing_records(doc, WINDOW)) == ("Dune", "光の庭")


def test_a_weekday_is_not_the_record():
    doc = {"url": "https://list.test/", "links": [], "table_headers": [{"offset": 0, "columns": ["Day", "Date", "Film"]}],
           "table_text": "Day\tDate\tFilm\nFri\tDec 4\tDune\nSat\tDec 5\tAlien\nSun\tDec 6\tHeat\n"}
    assert tuple(dated_listing_records(doc, WINDOW)) == ("Dune", "Alien", "Heat")


@pytest.mark.parametrize("budget", [220, 240, 260, 420])
def test_a_dated_row_keeps_its_own_tables_header(budget):
    from nullion.source_context_projection import _table_row_window

    first, second = "Film\tDate\nOld\tNov 2\n", "Arrives\tLeaves\tTitle\nDec 5\tJan 1\tNew\n"
    doc = {"table_text": first + second, "table_headers": [{"offset": 0, "columns": ["Film", "Date"]},
           {"offset": len(first), "columns": ["Arrives", "Leaves", "Title"]}]}
    row = (first + second).index("Dec 5")
    shown = [line for window in _table_row_window(doc, "/table_text", budget, preferred={row})
             for line in window["value"].splitlines()]
    if "Dec 5\tJan 1\tNew" in shown or budget == 420:
        assert shown.index("Dec 5\tJan 1\tNew") == shown.index("Arrives\tLeaves\tTitle") + 1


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
