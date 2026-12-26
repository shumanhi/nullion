"""An item chosen from a page's table keeps the facts from its own section."""
from types import SimpleNamespace

import pytest
from hypothesis import given, settings, strategies as st


TABLE = "/documents/0/table_text"


def heads(headings, rows, section=0, row=0):
    native = {"r": SimpleNamespace(output={"documents": [
        {"section_records": [{"title": title, "detail": "本文"} for title in headings]}]})}
    evidence = PublicationEvidence()
    evidence._native_rows["r", TABLE] = dict(enumerate(rows))
    scope = ("section", "r", f"/documents/0/section_records/{section}", None)
    return evidence.heads_only_row(scope, ("r", TABLE, row), native)


def entry(name, service="Canal", day="Fri 4 Dec"):
    return {"作品": name, "公開": day, "配信": service}


OWN = "光の庭: Canal, 4 December"


@pytest.mark.parametrize("headings,rows,expected", [
    ([OWN, "海の声: Canal, 4 December"], [entry("光の庭"), entry("海の声")], True),
    # A longer name is another item and does not make this one unclear.
    ([OWN, "光の庭園: Canal, 4 December"], [entry("光の庭"), entry("光の庭園")], True),
    # A second row or section with the same name can be another item.
    ([OWN], [entry("光の庭"), entry("光の庭", "Other", "Sat 5 Dec")], False),
    ([OWN, "光の庭"], [entry("光の庭")], False),
    ([OWN, OWN], [entry("光の庭")], False),
    # The heading has to repeat the row in full.
    (["光の庭: Canal, 5 December"], [entry("光の庭")], False),
    (["光の庭: Season 2, Canal, 4 December"], [entry("光の庭")], False),
    (["光の庭"], [entry("光の庭")], False),
])
def test_a_section_joins_only_the_row_its_heading_repeats(headings, rows, expected):
    assert heads(headings, rows) is expected


def test_a_section_never_joins_another_items_row():
    headings, rows = [OWN, "海の声: Canal, 4 December"], [entry("光の庭"), entry("海の声")]
    assert not heads(headings, rows, section=0, row=1)
    assert not heads(headings, rows, section=1, row=0)
    assert heads(headings, rows, section=1, row=1)


@settings(max_examples=60, deadline=None)
@given(names=st.lists(st.sampled_from(["光", "光の庭", "Éclats", "Éclats: Suite", "Б-2", "海"]), min_size=1, max_size=5),
       order=st.randoms(use_true_random=False))
def test_only_a_name_used_once_joins_its_own_row(names, order):
    rows = [entry(name) for name in names]
    places = list(range(len(names)))
    order.shuffle(places)
    headings = [f"{names[place]}: Canal, 4 December" for place in places]
    for section, place in enumerate(places):
        for row in range(len(rows)):
            assert heads(headings, rows, section, row) is (row == place and names.count(names[place]) == 1)


def shown_row(definition, claim, *, cell="Canal", joined=True):
    """The item is a table row dated 4 December. Its section also mentions 20 December."""
    from nullion.request_outcomes import _project_itemized_research, register_excerpt_reference, register_field_reference
    from nullion.tools import ToolResult

    url, heading = "https://guide.test/list", OWN if joined else "光の庭: Canal, 5 December"
    detail = "監督は田中。上映は 2026-12-20 まで。"
    table = f"作品\t公開\t配信\t製作\n光の庭\tFri 4 Dec\t{cell}\t"
    offset = table.index("光の庭")
    read = ToolResult("r", "browser_read_pages", "completed", {
        "result_kind": "browser_page_collection",
        "pages": [{"status": "completed", "requested_url": url, "page_url": url, "read_kind": "text"}],
        "documents": [{"url": url, "document_title": "一覧 2026", "observed_title": "一覧 2026", "links": [],
                       "text": f"一覧 2026\n{heading}\n{detail}", "atomic_text_capture": True, "table_text": table,
                       "table_headers": [{"offset": 0, "columns": ["作品", "公開", "配信", "製作"]}],
                       "section_records": [{"title": heading, "detail": detail}]}]})
    publication = PublicationEvidence()
    row = register_excerpt_reference(read, TABLE, offset, table[offset:], publication=publication)
    title = register_field_reference(read, "/documents/0/section_records/0/title", heading, publication=publication)
    section = register_excerpt_reference(read, "/documents/0/section_records/0/detail", 0, detail, publication=publication)
    publication.admit([row, title, section])
    plan = {"r": {"itemized": {"minimum": 1, "allow_alternative_items": True, "fields": [
        {"id": "x", "label": "詳細", "kind": "fact", "required": True, **definition}]}}}
    item, = _project_itemized_research([{"outcome": "r", "title": {"evidence_ref": row, "quote": "光の庭"}, "fields": [
        {"id": "x", "publication_status": "supported", "statement": claim,
         "evidence": {"evidence_ref": section, "quote": claim}}]}], plan, {"r": read}, publication=publication)
    return item.presentation.fields[0].value


def test_a_plain_fact_joins_through_the_whole_review():
    assert shown_row({}, "監督は田中") == "監督は田中"
    assert shown_row({}, "監督は田中", joined=False) is None


@pytest.mark.parametrize("definition,claim", [
    ({"date_window": {"start": "2026-12-15", "end": "2026-12-31"}}, "2026-12-20"),
    ({"order_by_date": "newest_first"}, "2026-12-20"),
    ({"source_labels": ["製作"]}, "監督は田中"),
])
def test_a_section_never_replaces_the_rows_own_date_or_empty_cell(definition, claim):
    assert not shown_row(definition, claim)
