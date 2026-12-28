"""Matching a value to offered choices, and noticing that a reported list goes on."""
import json

import pytest

from nullion.plugins.browser_plugin.adaptive_browser import _grounding
from nullion.plugins.browser_plugin.browser_choice import MAX_TYPED_TEXTS, matching_choice, texts_to_type
from nullion.plugins.browser_plugin.browser_listing import listing_coverage, row_shape, unreported_page
from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
from nullion.plugins.browser_plugin.browser_use_adapter import BrowserReport, PageEvidence, _browser_decision_page_view

AIRPORTS = ["Newark, New Jersey", "Newark Liberty International Airport (EWR)", "LaGuardia Airport (LGA)", "Newark, Delaware"]
ADDRESSES = ["Penn Station, New York, NY, 10001", "New York Penn Station, New York, NY, 10001",
             "New York Penn Station, New York, NY"]
STATIONS = ["New York, NY - Moynihan Train Hall (NYP)", "Newark, NJ - Newark, NJ (NWK)"]


@pytest.mark.parametrize("names,texts,expected", [
    (AIRPORTS, ["Newark (EWR)"], 1), (AIRPORTS, ["Newark", "EWR"], 1), (AIRPORTS, ["Newark"], None),
    (ADDRESSES, ["New York Penn Station", "NYP"], None), (STATIONS, ["New York Penn Station", "NYP"], 0),
    (["大阪空港", "東京空港"], ["大阪"], 0), (["東京駅", "東京空港"], ["東京"], None), (["東京", "東京空港"], ["東京"], 0),
    (["São Paulo", "Santos"], ["são paulo"], 0), (["Aéroport"], ["Aéro"], None),
    (["서울역", "부산역"], ["서울"], 0), (["Union", "Reunion"], ["Union"], 0), ([], ["A"], None)])
def test_only_one_clear_match_is_chosen(names, texts, expected):
    row = matching_choice([{"name": name, "target": str(index)} for index, name in enumerate(names)], texts)
    assert (row and row["target"]) == (None if expected is None else str(expected))


def test_shorter_texts_start_with_what_was_supplied():
    assert texts_to_type(["Newark (EWR)"]) == ["Newark (EWR)", "EWR", "Newark"]
    assert texts_to_type(["Washington Union Station", "WAS"])[:2] == ["Washington Union Station", "WAS"]
    assert len(texts_to_type(["a b c d e f g h"])) == MAX_TYPED_TEXTS


LINES = ["劇場 A", "10:05", "10:15", "字幕", "18:40", "19:10", "劇場 B", "10:30", "16", "17", "18"]


def cited(*rows):
    return [{"text_selection": {"start_line": first, "end_line": last}} for first, last in rows]


def test_a_list_that_goes_on_past_the_reported_rows_is_noticed():
    assert listing_coverage(LINES, cited((0, 2)), {0, 1, 2})["next_unread_line"] == 4
    # The rows nearby were all in view, so leaving them out was a decision and not an oversight.
    assert "next_unread_line" not in listing_coverage(LINES, cited((0, 2)), {0, 1, 2, 4, 5, 7})
    # The nearest line can be the same record's arrival time. The next departure still counts.
    trips = [line for hour in range(5, 12) for line in ("出発", f"{hour}:20", "到着", f"{hour + 3}:10", "")]
    assert listing_coverage(trips, cited((6, 6)), set(range(9)))["next_unread_line"] == 11


@pytest.mark.parametrize("row", [
    pytest.param(lambda n: [f"{n}:20 発", f"{n + 2}:10 着", *["詳細"] * 14, f"{900 + n} 円"], id="trains"),
    pytest.param(lambda n: [f"映画 {n}", *["字幕"] * 11, f"{n}:05", f"{n + 3}:15"], id="showtimes"),
    pytest.param(lambda n: [f"Lampe {n}", *["Beschreibung"] * 20, f"{n},99 €"], id="shop"),
])
def test_a_list_goes_on_when_only_the_rows_beside_the_reported_one_were_read(row):
    page = ["検索", *(line for n in range(1, 21) for line in row(n))]
    size = len(row(1))
    # Ten rows were in view and the third is reported, so the first unread one is far away from it.
    seen = set(range(1 + 10 * size))
    unread = listing_coverage(page, cited((1 + 2 * size, 3 * size)), seen)["next_unread_line"]
    assert 10 * size < unread <= 11 * size
    assert "next_unread_line" not in listing_coverage(page, cited((1 + 2 * size, 3 * size)), set(range(len(page))))


def test_similar_text_in_another_part_of_the_page_is_not_the_same_list():
    page = ["評価 4.7", *["説明"] * 60, "評価 4.8", "評価 4.9"]
    assert "next_unread_line" not in listing_coverage(page, cited((0, 0)), {0})


def test_plain_numbers_and_single_facts_are_not_lists():
    assert row_shape("16") is None and row_shape("劇場") is None and row_shape("6:30pm") == row_shape("10:15pm")
    assert listing_coverage(LINES, cited((8, 8)), set()) is None
    assert listing_coverage(["Total 5 kg", "x"], cited((0, 0)), set()) is None


def results_page(*rows, day="1月15日", controls="絞り込み"):
    """Each row is a name, a time and a price, as a results page lists them."""
    return ["検索", day, controls, *(line for name, time, price in rows for line in (name, "", time, f"{price} 円", "詳細"))]


FIRST = results_page(*[(f"列車 {n}", f"{n}:12 発", 900 + n) for n in range(4, 9)])
SECOND = results_page(*[(f"列車 {n}", f"{n}:20 発", 900 + n) for n in range(9, 14)])


def test_the_page_before_a_reported_one_is_part_of_the_same_list():
    reported = cited((3, 7))
    # Nothing of the first page was in view when the model reported from the second.
    assert unreported_page(SECOND, FIRST, reported, set()) == 3
    assert unreported_page(SECOND, FIRST, reported, set(range(12))) >= 12
    assert unreported_page(SECOND, FIRST, reported, set(range(len(FIRST)))) is None


def test_another_search_or_a_longer_copy_is_not_another_page():
    reported = cited((3, 7))
    other_day = ["検索", "1月16日", *["案内"] * 9, *FIRST[3:]]
    assert unreported_page(SECOND, other_day, reported, set()) is None
    # Loading more rows shows the earlier ones again.
    assert unreported_page([*FIRST, *SECOND[3:]], FIRST, reported, set()) is None
    assert unreported_page(SECOND, ["案内", "本日 5 件"], reported, set()) is None


def page_evidence(*texts):
    evidence = PageEvidence("web:operator", BrowserPolicy())
    evidence.pages = [{"source_id": number, "url": "https://example.test/list", "title": "", "path": None, "captured_at": "now",
                       "visible_text": "\n".join(lines), "text": "", "text_lines": lines, "controls": [], "frames": []}
                      for number, lines in enumerate(texts)]
    return evidence


def report(source_id, first, last, **fields):
    return BrowserReport.model_validate({"goal_status": "answered", "next_action": "report", "observations": [
        {"label": "列車", "semantic_role": "entity", "text_selection": {"source_id": source_id, "start_line": first, "end_line": last}}], **fields})


def test_only_the_view_a_report_was_written_from_counts_as_checked():
    lines = results_page(*[(f"列車 {n}", f"{n}:20 発", 900 + n) for n in range(5, 23)] * 8)
    evidence = page_evidence(lines)
    top, rest = evidence.page_state(), evidence.page_state(start_line=evidence.page_state()["next_start_line"])
    # The model read on and came back, so the rest was out of sight when it reported.
    for view in (top, rest, top):
        evidence.note_shown(view)
    last = [row["index"] for row in top["text_lines"] if row_shape(row["text"]) == row_shape("5:20 発")][-1]
    evidence.retain(report(0, last, last))
    evidence.note_reported()
    assert evidence.listings()[0]["next_unread_line"] > top["text_lines"][-1]["index"]
    evidence.note_shown(rest)
    evidence.note_reported()
    assert "next_unread_line" not in evidence.listings()[0]


def test_the_result_is_not_called_complete_while_a_page_of_the_list_is_unchecked():
    evidence = page_evidence(FIRST, SECOND)
    evidence.note_shown(evidence.page_state(source_id=1))
    evidence.retain(report(1, 5, 6))
    evidence.note_reported()
    other = evidence.listings()[-1]
    assert other["source_id"] == 0 and other["next_unread_line"] <= 5 and other["another_page_of_the_list"]
    result = evidence.result(error=None, elapsed=1, steps=1, done=True)
    assert result["report_status"] == "partial" and result["listing_coverage"] == {"rows_beside_reported_were_read": False}
    assert not any(character.isdigit() for text in result["unknowns"] for character in text)


def test_an_offered_page_of_the_list_is_decided_on_once():
    evidence = page_evidence(FIRST, SECOND)
    evidence.note_shown(evidence.page_state(source_id=1))
    evidence.retain(report(1, 5, 6))
    evidence.note_reported()
    offer = evidence.listings()[-1]
    earlier = evidence.page_state(source_id=offer["source_id"], rest_of_list=True)
    evidence.note_offered(earlier)
    evidence.note_shown(earlier)
    # The model compares with the page it reported from before it answers.
    evidence.note_shown(evidence.page_state(source_id=1))
    assert "next_unread_line" in evidence.listings()[-1]
    evidence.note_reported()
    assert not any("next_unread_line" in row for row in evidence.listings())


def test_an_offered_page_of_the_list_is_decided_on_once():
    evidence = page_evidence(FIRST, SECOND)
    evidence.note_shown(evidence.page_state(source_id=1))
    evidence.retain(report(1, 5, 6))
    evidence.note_reported()
    offer = evidence.listings()[-1]
    earlier = evidence.page_state(source_id=offer["source_id"], rest_of_list=True)
    evidence.note_offered(earlier)
    evidence.note_shown(earlier)
    # The model compares with the page it reported from before it answers.
    evidence.note_shown(evidence.page_state(source_id=1))
    assert "next_unread_line" in evidence.listings()[-1]
    evidence.note_reported()
    assert not any("next_unread_line" in row for row in evidence.listings())


def test_blank_lines_do_not_use_up_the_view():
    lines = [text for n in range(1, 601) for text in (f"行 {n}", "", " ")]
    evidence = page_evidence(lines)
    first = evidence.page_state()
    second = evidence.page_state(start_line=first["next_start_line"])
    assert [row["text"] for row in (*first["text_lines"], *second["text_lines"])] == [f"行 {n}" for n in range(1, 601)]
    # The size limits a view, not the number of lines, so a list of short lines is read at once.
    assert len(first["text_lines"]) > 400 and len(json.dumps(first["text_lines"], ensure_ascii=False)) < 15000
    assert second["next_start_line"] is None


def test_a_list_is_shown_whole_and_other_long_text_is_not():
    trains = [text for n in range(100) for text in (f"列車 {n}", f"{n}:20 発")]
    prose = [f"{chr(0x4e00 + n)}の説明です。" * 3 for n in range(200)]
    for lines, whole in ((trains, True), (prose, False), (prose + trains[:4], False)):
        view = _browser_decision_page_view(page_evidence(lines).page_state())
        assert (len(view["text_lines"]) == len(lines)) == whole and (view["next_start_line"] is None) == whole
    # A line that is shown to its last character is not cut.
    for size, cut in ((14000, False), (14001, True)):
        assert bool(page_evidence(["x" * size]).page_state()["text_lines"][0].get("truncated")) == cut


@pytest.mark.parametrize("last, following", [(20, 21), (399, None)])
def test_a_dialog_view_names_the_first_line_that_it_leaves_out(last, following):
    lines = [f"列車 {n}" for n in range(400)]
    text = _grounding(page_evidence(lines), {}, scope_text="\n".join(lines[max(5, last - 15):last + 1]))
    view = json.JSONDecoder().raw_decode(text[text.index('{"page"'):])[0]["page"]
    assert view["text_lines"][-1]["index"] == last and view["next_start_line"] == following


def test_an_unknown_role_does_not_cost_the_report():
    value = {"goal_status": "blocked", "next_action": "report", "source_failed": "access_refused",
             "observations": [{"label": "表示", "semantic_role": "背景", "source_id": 0, "quote": "アクセスできません"}]}
    parsed = BrowserReport.model_validate(value)
    assert parsed.observations[0].semantic_role == "context"
    evidence = page_evidence(["アクセスできません"])
    evidence.retain(parsed)
    assert evidence.result(error=None, elapsed=1, steps=0, done=True)["continuation"]["reason"] == "source_failed"


@pytest.mark.parametrize("status, failed", [(403, True), (429, True), (503, True), (200, False), (404, False)])
def test_an_error_status_names_the_failed_site_without_a_usable_decision(status, failed):
    evidence = page_evidence(["x"])
    evidence.note_refused(status)
    handoff = evidence.result(error="no decision", elapsed=1, steps=0, done=False)["continuation"]
    assert (handoff.get("reason") == "source_failed") is failed and ("web_search" in handoff["tool_names"]) is failed


def test_two_options_with_the_same_name_go_back_to_the_model():
    options = [{"target": "1", "name": "Springfield"}, {"target": "2", "name": "Springfield"}]
    assert matching_choice(options, ["Springfield"]) is None
    assert matching_choice([*options, {"target": "3", "name": "Springfield (SGF)"}], ["Springfield", "SGF"])["target"] == "3"


def test_an_identical_call_in_one_reply_runs_once_and_is_counted():
    from nullion.plugins.browser_plugin.adaptive_browser import _single_decision

    call = {"type": "tool_use", "name": "act", "input": {"target": "plus", "method": "click"}}
    decision = _single_decision({"content": [call, dict(call)]}, "act")
    assert decision["content"][0]["input"]["then"] == [] and decision["repeats_not_run"] == 1


def test_the_same_list_before_a_new_order_or_filter_is_not_another_page_of_it():
    for chosen, offered in ((0, True), (1, False)):
        evidence = page_evidence(FIRST, SECOND)
        evidence.pages[0]["choices_made"], evidence.pages[1]["choices_made"] = 0, chosen
        evidence.note_shown(evidence.page_state(source_id=1))
        evidence.retain(report(1, 5, 6))
        evidence.note_reported()
        assert any(row.get("another_page_of_the_list") for row in evidence.listings()) is offered


def test_only_a_choice_and_no_page_number_starts_a_new_list():
    evidence = page_evidence(FIRST)
    evidence.pages[0]["pager"] = [{"controls": ["2"], "more": True}]
    evidence.note_action("2", "click", chooses=True)
    evidence.note_action("次へ", "click")
    assert evidence._choices_made == 0
    evidence.note_action("安い順", "click", chooses=True)
    assert evidence._choices_made == 1
