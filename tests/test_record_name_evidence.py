"""A record keeps its evidence when a page prints its name with other details."""
from datetime import date
from types import SimpleNamespace

import pytest

from nullion.research_presentation import ResearchItem, ResearchItemField, render_research_items


@pytest.fixture(autouse=True)
def numeric_dates(monkeypatch):
    """A date in words depends on today. These tests are about what stands beside it."""
    from nullion import preferences
    monkeypatch.setattr(preferences, "format_readable_date", lambda day, date_format, *, today: day.isoformat())

TABLE = "/documents/0/table_text"


def guide(heading, rows):
    native = {"r": SimpleNamespace(output={"documents": [{"section_records": [{"title": heading, "detail": "本文"}]}]})}
    evidence = PublicationEvidence()
    evidence._native_rows["r", TABLE] = dict(enumerate(rows))
    scope = ("section", "r", "/documents/0/section_records/0", None)
    return evidence.heading_row(scope, {"json_pointer": scope[2] + "/title"}, native)


def row(name, service="Canal", day="Fri 4 Dec"):
    return {"作品": name, "公開": day, "配信": service}


@pytest.mark.parametrize("heading,rows,expected", [
    ("光の庭: Canal, 4 December", [row("海の声"), row("光の庭")], "光の庭"),
    ("光の庭：Canal、Fri 4 Dec", [row("光の庭")], "光の庭"),
    ("Éclats: Suite: Canal, 4 December", [row("Éclats"), row("Éclats: Suite")], "Éclats: Suite"),
    # Another day, season, year or word is not in that row, or can be another edition.
    ("光の庭: Canal, 28 December", [row("光の庭")], None),
    ("光の庭: Canal, 4 December 2025", [row("光の庭", day="4 December 2026")], None),
    ("光の庭: Season 2, Canal, 4 December", [row("光の庭")], None),
    ("光の庭: Season 4, 4 December", [row("光の庭", "Season 4")], None),
    ("光の庭: 続編", [row("光の庭")], None),
    ("光の庭: Canal", [row("光の庭")], None),
    ("光の庭園: Canal, 4 December", [row("光の庭")], None),
    ("光の庭", [row("光の庭")], None),
    # Two rows with one name can be two records.
    ("光の庭: Canal, 4 December", [row("光の庭"), row("光の庭", "Canal", "December 4")], None),
])
def test_a_heading_takes_only_the_row_it_repeats_in_full(heading, rows, expected):
    found = guide(heading, rows)
    assert (found and found[1]) == expected


ROW = (("r", TABLE, 0), "光の庭", "Canal", 12, 4, frozenset({"2026"}))


@pytest.mark.parametrize("label,others,heading,text,expected", [
    ("63%\n光の庭\n最新 12月4日", [], "光の庭", "Canal · Dec 4, 2026", True),
    ("光の庭", [], "光の庭", "Canal\n2026年12月4日", True),
    ("光の庭 続編", [], "光の庭", "Canal · Dec 4, 2026", False),
    ("光の庭", [], "光の庭 (1998)", "Canal · Dec 4, 2026", False),
    ("光の庭", [{"url": "https://list.test/other", "text": "光の庭"}], "光の庭", "Canal · Dec 4, 2026", False),
    ("光の庭", [{"url": "https://list.test/a", "text": "光の庭"}], "光の庭", "Canal · Dec 4, 2026", True),
    # An older work or season with the same name, even beside this year's copyright.
    ("39%\n光の庭", [], "光の庭", "Canal. Released 1989. Copyright 2026", False),
    ("39%\n光の庭", [], "光の庭", "Canal · Dec 4, 1989 · © 2026", False),
    ("39%\n光の庭", [], "光の庭", "Canal · Season 1 · Dec 14, 2026", False),
    ("39%\n光の庭", [], "光の庭", "Canal · Dec 4", False),
    ("39%\n光の庭", [], "光の庭", "別の配信 · Dec 4, 2026", False),
])
def test_a_short_name_counts_only_beside_the_same_service_and_day(label, others, heading, text, expected):
    target = "https://list.test/a"
    native = {"r": SimpleNamespace(output={"documents": [
        {"url": "https://list.test/", "links": [{"url": target, "text": label}, *others]},
        {"url": target, "primary_heading": heading, "text": text}]})}
    evidence = PublicationEvidence()
    listed = {"invocation_id": "r", "json_pointer": "/documents/0/links/0/text"}
    assert evidence.listed_and_opened(listed, ROW, native) is expected
    opened = {"invocation_id": "r", "json_pointer": "/documents/1/text"}
    if label.splitlines()[0] == "39%":
        assert evidence.shows_heading_row(opened, ROW, native) is False
    assert not evidence.shows_heading_row(opened, (*ROW[:-1], frozenset()), native)


@pytest.mark.parametrize("text,cell,once", [
    ("Fri 4 Dec", "a", True), ("Fri 4 Dec", "b", False), ("Sat 5 Dec", "a", False),
    ("4 Dec, 9pm ET", "a", False), ("4 December 21:00", "a", False), ("4 Dec 3am", "a", False),
    ("4 Dec (UK)", "a", False), ("December 2026", "a", False)])
def test_one_date_is_shown_once_and_nothing_beside_it_is_lost(text, cell, once):
    day = date(2026, 12, 4)
    fields = (ResearchItemField("期間", "fact", day.isoformat(), source_day=day, value_ref="a"),
              ResearchItemField("公開日", "fact", text, value_ref=cell))
    shown = render_research_items((ResearchItem("光の庭", "https://guide.test/", fields, ""),))
    assert ("期間" in shown) is (not once), shown
    assert ("2026-12-04" if once else text) in shown and "公開日" in shown
    # A date hidden as a repeat of the listing keeps the period, with its year.
    listed = render_research_items((ResearchItem("光の庭", "https://guide.test/", fields, text),))
    assert "2026-12-04" in listed
    # Without the plain field, the period is still shown.
    assert "期間" in render_research_items((ResearchItem("光の庭", "https://guide.test/", fields[:1], ""),))


@pytest.mark.parametrize("sites,direct,expected", [
    ("abcdefgh", 0, 5), ("aaaaa", 0, 2), ("aabbb", 0, 4), ("aaaa", 1, 2), ("", 5, 2)])
def test_result_links_count_toward_the_site_shown_with_them(monkeypatch, sites, direct, expected):
    from nullion.plugins.browser_plugin.browser_reads import PageReadBatch, _page_parallelism
    from nullion.search_coverage import search_result_sites

    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", "https://engine.example/search?q={searchTerms}")
    search = "https://engine.example/search?q=lamps"
    links = [{"url": f"https://engine.example/go/v1#{i}", "listing_content_link": True,
              "text": f"店\nhttps://{site}-shop.com › lamps\n灯り {i}"} for i, site in enumerate(sites)]
    result = SimpleNamespace(tool_name="browser_read_pages", status="completed", error=None, output={
        "result_kind": "browser_page_collection", "pages": [{"status": "completed", "read_kind": "text", "requested_url": search, "page_url": search,
                                                             "data": {"url": search}}],
        "documents": [{"url": search, "document_title": "lamps - Engine", "publisher_collection": True,
                       "status": "completed", "links": links}]})
    urls = [link["url"] for link in links] + [f"https://www.a-shop.com/{i}" for i in range(direct)]
    shown = search_result_sites([result], urls)
    assert list(shown.values()) == [f"{site}-shop.com" for site in sites]
    batch = PageReadBatch(pages=[{"url": url, "read_kind": "text"} for url in urls], independent_pages=True)
    assert _page_parallelism(batch, True, shown) == expected
    # Without a displayed site, every link counts toward the engine.
    assert not sites or _page_parallelism(batch, True) <= 2 + bool(direct)


@pytest.mark.parametrize("event,schedule,shortlist,ids", [
    ("release", False, True, ["w"]), ("opening", False, True, ["w", "o"]),
    ("other", False, True, ["w", "o"]), ("release", True, True, ["w", "o"]),
    ("release", False, False, ["w", "o"])])
def test_a_shortlist_states_one_events_date_once(event, schedule, shortlist, ids):
    from nullion.request_outcomes import _normalize_itemized_fields

    window = {"start": "2026-12-03", "end": "2026-12-24", **({"match": "schedule"} if schedule else {})}
    fields = [{"id": "w", "label": "期間", "event": "release" if event == "opening" else event, "mode": "window",
               "role": "required_for_inclusion", "date_window": window},
              {"id": "o", "label": "順", "event": event, "mode": "rank", "order_by_date": "newest_first"}]
    kept = _normalize_itemized_fields(fields, open_shortlist=shortlist)
    assert [field["id"] for field in kept] == ids
    assert [field["order_by_date"] for field in kept if field.get("order_by_date")] == ["newest_first"]


def test_a_date_merge_never_changes_the_order_or_a_stored_plan():
    from nullion.request_outcomes import _normalize_itemized_fields

    def period(role="required_for_inclusion", event="release"):
        return {"id": "w", "label": "期間", "event": event, "mode": "window", "role": role,
                "date_window": {"start": "2026-12-03", "end": "2026-12-24"}}

    def sort(name="o", event="release", role="optional_if_available"):
        return {"id": name, "label": "順 " + name, "event": event, "mode": "rank", "role": role,
                "order_by_date": "newest_first"}

    def ids(fields, **options):
        return [field["id"] for field in _normalize_itemized_fields(fields, open_shortlist=True, **options)]

    # Sort priority follows field order, and a preferred period can order by year alone.
    assert ids([sort("a"), sort("b", "opening"), period()]) == ["a", "b", "w"]
    assert ids([period("optional_if_available"), sort()]) == ["w", "o"]
    # A plan stored with both fields keeps both.
    both = {field["id"]: field for field in _normalize_itemized_fields([period(), sort()])}
    assert set(both) == {"w", "o"}
    assert ids([period(), sort()], previous=both) == ["w", "o"]
    # A merged plan stays merged when the original fields are sent again in any role.
    merged = {field["id"]: field for field in _normalize_itemized_fields([period(), sort()], open_shortlist=True)}
    assert set(merged) == {"w"}
    for role in ("optional_if_available", "requested_fact"):
        assert ids([period(), sort(role=role)], previous=merged) == ["w"]
