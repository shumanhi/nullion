"""Later browser steps run only on the control that was meant, and only after the page did what was expected."""
import asyncio

import pytest
from pydantic import ValidationError

from nullion.plugins.browser_plugin.browser_checked_steps import (
    CheckCount, CheckedControls, CheckedStep, checked_steps_enabled, expected_change, next_step, settled, step_receipt)
from nullion.plugins.browser_plugin.crawl4ai_navigation import TargetUnavailable


def _row(target, name, **fields):
    return {"target": target, "name": name, "kind": "button", "local": True, "foreground": True, **fields}


def _page(*rows, url="https://example.test/find", text="", scope=False, popups=(), controls=()):
    return {"url": url, "text": text, "scope": scope, "popupIds": list(popups), "actions": list(rows), "controls": list(controls)}


OPENER = _row("n1", "日付", expanded="false")
SEARCH = _row("n2", "検索")
FORM = _page(OPENER, SEARCH)
OPENED = _page({**OPENER, "expanded": "true"}, SEARCH, _row("n3", "1月8日 金曜日"), _row("n4", "1月18日 月曜日"), popups=["p1"])
CLICK = CheckedStep(target="n1", method="click")


def _words(control, **fields):
    return CheckedStep(control=control, method="click", **fields)


def test_the_switch_is_off_by_default(monkeypatch):
    monkeypatch.delenv("NULLION_BROWSER_CHECKED_STEPS", raising=False)
    assert not checked_steps_enabled()
    monkeypatch.setenv("NULLION_BROWSER_CHECKED_STEPS", "1")
    assert checked_steps_enabled()


def test_a_control_that_an_earlier_step_shows_is_found_by_its_words():
    step, reason = next_step(CLICK, _words("1月8日 金曜日"), FORM, OPENED, FORM)
    assert reason is None and step.target == "n3"


@pytest.mark.parametrize("names,wanted,expected", [
    (["Friday, January 8, 2027. Available", "Monday, January 18, 2027"], "January 8, 2027", "a0"),
    (["January 18", "January 28"], "January 8", "control_not_found"),
    (["Search all filters"], "Search", "control_not_found"),
    (["Search all filters", "Search"], "search", "a1"),
    (["1月8日 金曜日", "1月18日 月曜日"], "1月8日", "a0"),
    (["16", "16 results"], "1", "control_not_found"),
    (["Details", "Details"], "Details", "several_controls_fit"),
    (["January 8 morning", "January 8 evening"], "January 8", "several_controls_fit"),
])
def test_words_name_one_control_or_none(names, wanted, expected):
    after = _page(OPENER, *(_row(f"a{index}", name) for index, name in enumerate(names)))
    step, reason = next_step(CLICK, _words(wanted), _page(OPENER), after, _page(OPENER))
    assert (step.target if step else reason) == expected


def test_the_heading_tells_two_days_with_the_same_number_apart():
    after = _page(OPENER, _row("a1", "16", under="January 2027"), _row("a2", "16", under="February 2027"))
    assert next_step(CLICK, _words("16"), _page(OPENER), after, FORM)[1] == "several_controls_fit"
    assert next_step(CLICK, _words("16", within="February 2027"), _page(OPENER), after, FORM)[0].target == "a2"


def test_a_control_behind_an_open_panel_is_not_used():
    after = _page(OPENER, _row("a1", "Show results", local=False), scope=True)
    assert next_step(CLICK, _words("Show results"), _page(OPENER), after, FORM)[1] == "control_not_found"


def test_only_a_text_field_can_be_filled():
    after = _page(OPENER, _row("a1", "Guests"), _row("a2", "Guests", editable=True))
    step = CheckedStep(control="Guests", method="fill", arguments=["2"])
    assert next_step(CLICK, step, _page(OPENER), after, FORM)[0].target == "a2"


@pytest.mark.parametrize("after,expected", [
    ({**FORM, "url": "https://example.test/find?day=8"}, None),
    ({**FORM, "url": "https://example.test/checkout"}, "page_changed"),
    ({**FORM, "url": "https://other.test/find"}, "page_changed"),
    (_page(_row("m1", "日付"), _row("m2", "検索")), "page_changed"),
    (_page(OPENER, _row("n2", "予約を確定")), "control_changed"),
    (_page(OPENER), "control_changed"),
    (OPENED, "choices_opened"),
])
def test_a_listed_control_has_to_be_as_the_model_saw_it(after, expected):
    assert next_step(CLICK, CheckedStep(target="n2", method="click"), FORM, after, FORM)[1] == expected


def test_a_control_that_changed_two_steps_ago_still_ends_the_steps():
    changed = _page(OPENER, _row("n2", "予約を確定"))
    # The button became another one during the first step. It is the same before and after the second.
    assert next_step(CLICK, CheckedStep(target="n2", method="click"), changed, changed, FORM)[1] == "control_changed"


ANY = "something_changed"


@pytest.mark.parametrize("expect,words,after,seen", [
    ("opens", "1月18日", OPENED, True), ("opens", "2月", OPENED, ANY), ("opens", "2月", FORM, False), ("opens", None, FORM, False), ("opens", None, OPENED, ANY),
    ("set", "1月8日", _page({**OPENER, "name": "日付 1月8日"}, SEARCH), True),
    ("set", "1月9日", _page({**OPENER, "name": "日付 1月8日"}, SEARCH), ANY),
    ("set", "日付", _page({**OPENER, "name": "日付 1月8日"}, SEARCH), ANY),
    ("set", "日付", _page({**OPENER, "expanded": "true"}, SEARCH), ANY),
    ("set", None, _page({**OPENER, "name": "日付 1月8日"}, SEARCH), True),
    ("set", None, _page(OPENER, _row("n2", "検索 2")), ANY), ("set", None, FORM, False),
    ("shows", "6 件", {**FORM, "text": "見出し\n空席 6 件"}, True), ("shows", "6 件", {**FORM, "text": "空席 16 件"}, ANY),
    ("shows", "6 件", {**FORM, "text": "広告 6\n件名"}, ANY),
    ("shows", None, FORM, False), ("shows", None, {**FORM, "text": "広告"}, ANY),
])
def test_the_expected_change_is_read_from_the_page(expect, words, after, seen):
    step = CheckedStep(target="n1", method="click", expect=expect, expect_words=words)
    assert expected_change(step, FORM, after)["seen"] == seen
    # This next control was there before the step. So it runs only if the step did what was expected, or expected no words.
    stopped = seen is False or seen == ANY and words is not None
    assert (next_step(step, _words(after["actions"][0]["name"]), FORM, after, FORM)[1] == "expected_change_not_seen") is stopped


@pytest.mark.parametrize("words", ["Nonstop", "true", None])
@pytest.mark.parametrize("before,after,seen", [("true", "false", False), ("false", "true", True), ("true", "true", False)])
def test_a_filter_that_was_on_and_is_now_off_is_not_set(words, before, after, seen):
    step = CheckedStep(target="f", method="click", expect="set", expect_words=words)
    old, new = (_page(_row("f", "Nonstop only", checked=state)) for state in (before, after))
    assert expected_change(step, old, new)["seen"] is seen


def test_a_chosen_mark_that_goes_away_is_not_set():
    old, new = _page(_row("t", "Nonstop", active="true")), _page(_row("t", "Nonstop"))
    step = CheckedStep(target="t", method="click", expect="set", expect_words="Nonstop")
    assert expected_change(step, old, new)["seen"] is False and expected_change(step, new, old)["seen"] is True


def test_words_that_were_there_before_prove_nothing():
    page = {**FORM, "text": "空席 6 件"}
    assert expected_change(CheckedStep(target="n1", method="click", expect="shows", expect_words="6 件"), page, page)["seen"] is False
    field = _row("n5", "From", editable=True, control_index=0)
    old, new = (_page({**field, "expanded": state}, controls=[{"value": value}]) for state, value in (("false", "Boston"), ("true", "Boston South")))
    step = CheckedStep(target="n5", method="click", expect="set", expect_words="Boston")
    assert expected_change(step, old, new)["seen"] == ANY


def test_a_day_that_closes_its_calendar_is_unclear_without_words():
    day = CheckedStep(target="n3", method="click", expect="set")
    assert expected_change(day, OPENED, _page({**OPENER, "name": "1月8日"}, SEARCH))["seen"] == ANY
    assert expected_change(day, OPENED, OPENED)["seen"] is False


def test_a_typed_value_counts_as_set():
    field = _row("n5", "人数", editable=True, control_index=0)
    before, after = (_page(field, controls=[{"label": "人数", "value": value, "checked": False, "selected": None}]) for value in ("", "2"))
    step = CheckedStep(target="n5", method="fill", arguments=["2"], expect="set", expect_words="2")
    assert expected_change(step, before, after)["seen"] is True and expected_change(step, before, before)["seen"] is False
    # Something else on the page moved on, but the field did not take the value.
    assert expected_change(step, before, {**before, "text": "広告"})["seen"] is False


@pytest.mark.parametrize("asked,words,value,picked,goes_on", [
    (["01/15/2027"], "Jan 15", "01/15/2027", None, True),
    (["John F. Kennedy International Airport", "JFK"], "John F. Kennedy", "New York", "John F. Kennedy International Airport (JFK)", True),
    (["San Jose, CA"], "San Jose, CA", "San Jose, Costa Rica", None, False),
    (["San Jose, CA", "San Jose"], "San Jose, CA", "San Jose, Costa Rica", "San Jose, Costa Rica", False),
    (["San Jose"], "San Jose, CA", "San Jose, Costa Rica", "San Jose, Costa Rica", False),
    (["Paris"], "Paris, France", "Paris, Texas", "Paris, Texas", False), (["San Jose"], "San Jose, CA", "San Jose", None, False),
    (["San Jose"], "San Jose, CA", "SJC", "San Jose, CA, USA", True), (["San Jose"], None, "SJC", "San Jose, CA, USA", True),
])
def test_a_field_has_to_take_what_was_asked_for_however_the_site_shows_it(asked, words, value, picked, goes_on):
    field = _row("n5", "Where", editable=True, control_index=0)
    before, after = (_page(field, SEARCH, controls=[{"value": now}]) for now in ("", value))
    step = CheckedStep(target="n5", method="fill", arguments=asked, expect="set", expect_words=words)
    choice = {"status": "chosen", "tried": asked, "picked": [picked]} if picked else None
    assert expected_change(step, before, after, choice)["seen"] == (True if goes_on else ANY)
    assert next_step(step, CheckedStep(target="n2", method="click"), before, after, before, choice)[1] == (
        None if goes_on else "expected_change_not_seen")


def test_another_number_than_expected_ends_the_steps():
    more, guests = _row("p", "Add adult"), _row("g", "Guests", control_index=0)
    before, after = (_page(more, guests, SEARCH, controls=[{"value": value}]) for value in ("1 adult", "3 adults"))
    step = CheckedStep(target="p", method="click", expect="set", expect_words="2 adults")
    assert next_step(step, CheckedStep(target="n2", method="click"), before, after, before)[1] == "expected_change_not_seen"


@pytest.mark.parametrize("day,target", [("15", None), ("January 15, 2027", None), ("February 15, 2027", "x1")])
def test_a_day_is_used_after_other_words_only_if_the_step_brought_it(day, target):
    """The calendar still shows January, perhaps redrawn. Only a day that was not there before proves the new month."""
    following, step = _row("n7", "Next month"), CheckedStep(target="n7", method="click", expect="shows", expect_words="Feb 2027")
    before = _page(following, _row("d1", "15"), _row("d2", "January 15, 2027"), text="January 2027")
    after = _page(following, _row("x0", "15"), _row("x2", "January 15, 2027"), _row("x1", "February 15, 2027"), text="Loading")
    found, reason = next_step(step, _words(day), before, after, _page(following))
    assert (found.target if found else reason) == (target or "expected_change_not_seen")


@pytest.mark.parametrize("wanted,listed_name", [("Room 1", "Remove room 1"), ("1 adult", "Decrease 1 adult")])
def test_words_never_pick_a_listed_control_that_only_contains_them(wanted, listed_name):
    page = _page(OPENER, _row("n6", listed_name))
    assert next_step(CLICK, _words(wanted), page, page, page)[1] == "control_not_found"
    assert next_step(CLICK, _words(listed_name), page, page, page)[0].target == "n6"


def test_the_receipt_names_the_control_that_was_really_used():
    step = next_step(CLICK, _words("1月8日"), FORM, OPENED, FORM)[0]
    assert step_receipt(step, ("button", "1月8日 金曜日"), None) == {"did": "click", "on": "1月8日 金曜日", "asked_for": "1月8日"}


def test_a_late_control_is_waited_for_and_a_missing_one_only_for_a_while(monkeypatch):
    monkeypatch.setattr("nullion.plugins.browser_plugin.browser_checked_steps.CHECK_SECONDS", 1)
    seen = []

    async def capture(previous):
        seen.append(previous)
        return OPENED if len(seen) > 1 else FORM

    assert asyncio.run(settled(CLICK, _words("1月8日"), FORM, FORM, capture, FORM)) is OPENED and len(seen) == 2
    seen.clear()
    assert asyncio.run(settled(CLICK, _words("3月8日"), FORM, FORM, capture, FORM)) is OPENED and len(seen) < 5
    seen.clear()
    assert asyncio.run(settled(CLICK, None, FORM, FORM, capture, FORM)) is FORM and not seen


def test_a_changed_page_with_other_words_is_waited_for_only_briefly(monkeypatch):
    monkeypatch.setattr("nullion.plugins.browser_plugin.browser_checked_steps.WORDS_SECONDS", 0.5)
    seen, step = [], CheckedStep(target="n1", method="click", expect="shows", expect_words="6 件")
    other, right = {**FORM, "text": "読み込み中"}, {**FORM, "text": "空席 6 件"}

    def run(*pages):
        async def capture(previous):
            seen.append(previous)
            return pages[min(len(seen), len(pages)) - 1]
        seen.clear()
        return asyncio.run(settled(step, None, FORM, other, capture, FORM))

    assert run(other, right) is right and len(seen) == 2
    assert run(other) is other and len(seen) == 2
    # The next control was there before, so the page gets the full time to show the words.
    seen.clear()
    monkeypatch.setattr("nullion.plugins.browser_plugin.browser_checked_steps.CHECK_SECONDS", 1.5)

    async def slow(previous):
        seen.append(previous)
        return right if len(seen) > 3 else other

    assert asyncio.run(settled(step, _words("検索"), FORM, other, slow, FORM)) is right and len(seen) == 4


def test_the_model_gets_ids_for_listed_controls_and_words_for_later_ones():
    controls = CheckedControls({"a1": "n1", "a2": "n2"})
    assert controls.schema["properties"]["target"]["enum"] == ["a1", "a2"] and "control" not in controls.schema["properties"]
    action = controls.resolve({"target": "a1", "method": "click", "expect": "opens", "then": [
        {"control": "1月8日", "method": "click"}, {"target": "a2", "method": "click", "control": "検索"},
        {"target": "a9", "method": "click"}, {"target": "a1", "method": "click"}]})
    assert (action.target, [(step.target, step.control) for step in action.then]) == ("n1", [(None, "1月8日"), ("n2", None)])
    with pytest.raises(TargetUnavailable):
        controls.resolve({"target": "a9", "method": "click"})
    with pytest.raises(ValidationError):
        controls.resolve({"target": "a1", "method": "click", "then": [{"method": "click"}]})


def test_the_counts_tell_a_strict_check_from_a_step_that_failed():
    for following, name in ((CLICK, "failed_check_step_repeated"), (CheckedStep(target="n2", method="click"), "failed_check_went_on")):
        performance = {}
        checks = CheckCount(performance)
        checks.planned([CLICK, CLICK])
        checks.checked(False)
        checks.stopped(CLICK, "expected_change_not_seen", CLICK, FORM, ("button", "日付"))
        checks.planned([following])
        assert checks.surprises[0]["why"] == "expected_change_not_seen" and "surprises" not in performance
        assert performance == {"plans_of_2": 1, "checks_failed": 1, "stopped_expected_change_not_seen": 1, "plans_of_1": 1, name: 1}


def test_a_surprise_has_the_same_key_in_another_run_and_no_words():
    def surprise(following, reason="control_not_found"):
        checks = CheckCount({})
        checks.stopped(CLICK, reason, following, FORM, ("button", "日付"))
        return checks.surprises[0]

    assert surprise(_words("Room  1")) == surprise(_words("room 1")) != surprise(_words("Room 2"))
    assert surprise(CheckedStep(target="n2", method="click"), "control_changed")["control"] == surprise(_words("検索"))["control"]
    assert "room" not in repr(surprise(_words("Room 1"))).lower()
