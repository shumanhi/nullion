"""The worker sees one page at a time. These steps tell it what it has already tried."""
import json
from types import SimpleNamespace

import pytest

from nullion.plugins.browser_plugin.browser_trail import STEPS_SHOWN, Trail
from nullion.plugins.browser_plugin.crawl4ai_navigation import NavigationStep


def _page(text, *, url="https://example.org/", expanded=None, value="", target="n1"):
    return {"url": url, "title": "見出し", "text": text, "controls": [{"label": "場所", "value": value}],
            "actions": [{"target": target, "kind": "button", "name": "日付", "expanded": expanded, "foreground": True}]}


START = _page("a")


def _step(method="click", *arguments):
    return SimpleNamespace(method=method, arguments=list(arguments))


def test_a_menu_that_opens_and_closes_is_recognized_with_new_ids():
    trail = Trail(_page("a", expanded="false"))
    trail.add(_step(), ("button", "日付"), START, _page("a", expanded="true", target="n2"))
    trail.add(_step(), ("button", "日付"), START, _page("a", expanded="false", target="n3"))
    trail.add(_step(), ("button", "日付"), START, _page("a", expanded="true", target="n4"))
    assert [row["result"] for row in trail.steps] == ["page_changed", "back_to_the_start", "same_view_as_after_step_1"]


def test_a_new_value_and_a_new_address_are_not_a_return():
    trail = Trail(_page("a"))
    trail.add(_step("fill", "東京"), ("textbox", "場所"), START, _page("a", value="東京"), choice={"tried": ["東京"], "picked": ["東京, 日本"]})
    trail.add(_step(), ("button", "検索"), START, _page("a", value="東京", url="https://example.org/s"))
    first, second = trail.steps
    assert first["result"] == "page_changed" and first["with"] == "東京" and "東京, 日本" in first["picked"]
    assert second["result"] == "another_page" and second["page"] == "見出し"


@pytest.mark.parametrize("outcome,result", [({"changed": False}, "nothing_changed"), ({"failed": True}, "did_not_run")])
def test_a_step_without_an_effect_says_so(outcome, result):
    trail = Trail(_page("a"))
    trail.add(_step(), None, START, _page("a"), **outcome)
    assert trail.steps[0]["result"] == result


def test_the_record_stays_short_and_keeps_its_numbers():
    trail = Trail(_page("a"))
    assert trail.shown() == {}
    for index in range(STEPS_SHOWN + 5):
        trail.add(_step("fill", "x" * 500), ("textbox", "y" * 500), START, _page(str(index)))
    shown = trail.shown()["your_steps_so_far"]["steps"]
    assert len(shown) == STEPS_SHOWN and shown[-1]["step"] == STEPS_SHOWN + 5
    assert len(json.dumps(shown)) < 8000


def test_a_pressed_row_that_says_more_than_its_name_here_says_where_to_read_it():
    before, after = _page("a"), {**_page("b"), "url": "https://example.test/return"}
    place, press = {"source_id": 4, "control_index": 7}, SimpleNamespace(method="click", arguments=[])
    for name, options, kept in (("便 " + "17:59 発 21:05 着 " * 6, {}, True), ("次へ", {}, False),
                                ("便 " * 60, {"changed": False}, False), ("便 " * 60, {"failed": True}, False)):
        trail = Trail(before)
        trail.add(press, ("link", name), before, after, read_on=place, **options)
        shown = trail.shown()["your_steps_so_far"]
        assert (shown["steps"][0].get("read_on") == place) is kept and ("read_on" in shown["note"]) is kept


def test_a_report_stands_between_the_steps_with_what_it_left_open():
    trail = Trail(START)
    trail.add(_step(), ("button", "検索"), START, _page("a"))
    assert "report" not in str(trail.shown())
    trail.reported(19, {6}, ["大活字版の所蔵館"])
    trail.add(_step(), ("button", "閉じる"), _page("a"), START)
    steps = trail.shown()["your_steps_so_far"]["steps"]
    assert steps[1] == {"step": 2, "did": "report", "facts_kept": 19, "source_ids": [6], "still_missing": ["大活字版の所蔵館"]}
    assert steps[2]["step"] == 3 and steps[2]["result"] == "back_to_the_start"
    assert "only adds to it" in trail.shown()["your_steps_so_far"]["note"]


def test_the_trail_names_the_field_that_got_the_text_and_a_failed_choice_only_when_it_failed():
    capture = {"url": "https://example.test/", "text": "", "actions": [], "controls": []}
    trail = Trail(capture)
    for choice in ({"status": "accepted_typed_text", "typed": "大阪"}, {"status": "typed_in_opened_field", "field": "出発地"},
                   {"status": "nothing_typed"}):
        trail.add(NavigationStep(target="a", method="fill", arguments=["大阪"]), ("input", "場所"), capture, capture, choice=choice)
    assert [(row.get("typed_into"), "picked" in row) for row in trail.steps] == [(None, False), ("出発地", False), (None, True)]
