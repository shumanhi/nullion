"""A search in a captured page finds a dropdown by its label and its choices, also when the site hides the real one."""
import pytest

from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
from nullion.plugins.browser_plugin.browser_use_adapter import PageEvidence


@pytest.mark.parametrize("query,choices", [("受取時刻", None), ("10:00", [{"text": "午前 10:00", "value": "t-10"}]),
                                           ("午前", [{"text": "午前 9:00", "value": "t-9"}, {"text": "午前 10:00", "value": "t-10"}])])
@pytest.mark.parametrize("visible", [True, False])
def test_a_search_finds_a_dropdown_and_the_value_to_select(visible, query, choices):
    page = PageEvidence("operator", BrowserPolicy())
    options = [{"text": "選択", "value": "", "selected": True}, {"text": "午前 8:00", "value": "t-8", "disabled": True},
               {"text": "午前 9:00", "value": "t-9"}, {"text": "午前 10:00", "value": "t-10"}]
    page.pages = [{"title": "車", "url": "https://example.test/", "visible_text": "", "text_lines": ["予約"], "controls": [
        {"tag": "SELECT", "label": "受取時刻", "visible": visible, "options": options},
        {"tag": "BUTTON", "label": "午前 10:00 受取時刻", "visible": False}]}]
    found = page.page_state(queries=[query])["controls"]
    # A hidden button can't be pressed, so it stays out. A closed choice can't be selected.
    assert [row["control_index"] for row in found] == [0]
    assert found[0].get("matching_options") == choices and "options" not in found[0]


def _page(controls, lines=("予約",)):
    page = PageEvidence("operator", BrowserPolicy())
    page.pages = [{"title": "旅", "url": "https://example.test/", "visible_text": "", "text_lines": list(lines), "controls": controls}]
    return page


def _menu(label, texts, value=str, visible=False):
    return {"tag": "SELECT", "label": label, "visible": visible, "options": [{"text": text, "value": value(text)} for text in texts]}


def test_a_control_of_that_name_comes_before_lists_that_only_have_it_among_their_choices():
    view = _page([*[_menu(f"一覧 {n}", ["国 A", "国 B"]) for n in range(12)],
                  {"tag": "BUTTON", "label": "国を選択", "visible": True}]).page_state(queries=["国"])
    match = view["query_matches"][0]
    assert view["controls"][0]["label"] == "国を選択" and match["total_control_matches"] == 13
    # The rest can still be read, from the first one that is not shown.
    shown = {row["control_index"] for row in view["controls"]}
    assert match["next_control_index"] == min(set(range(1, 12)) - shown)


def test_long_choices_never_hide_their_dropdown():
    view = _page([_menu("色", [f"赤 {n}" for n in range(9)], lambda text: text * 180, visible=True)]).page_state(queries=["赤"])
    assert [row["control_index"] for row in view["controls"]] == [0]
    assert view["controls"][0]["matching_option_count"] == 9
    assert sum(len(option["value"]) for option in view["controls"][0].get("matching_options", ())) <= 1250


def test_a_second_choice_of_the_same_dropdown_is_something_new():
    page = _page([_menu("時刻", ["10:00", "16:00"])])
    first, second = page.page_state(queries=["10:00"]), page.page_state(queries=["16:00"])
    page._seen.setdefault(page._same_text(0), set()).update(page._items(first))
    assert page.adds_nothing(first) and not page.adds_nothing(second)


def test_a_word_only_among_choices_still_brings_the_closest_lines():
    view = _page([_menu("国", ["大阪 府", "京都 府"])], ["大阪 の 宿 一覧", "お知らせ"]).page_state(queries=["大阪 府"])
    assert view["query_matches"][0]["only_among_choices"] is True
    assert view["closest_lines"][0]["lines"][0]["text"] == "大阪 の 宿 一覧"


def test_reading_on_shows_every_match_and_always_something_new():
    page = _page([{"tag": "INPUT", "label": "検索", "visible": True}, *[_menu(f"一覧 {n}", ["部屋 1", "部屋 2"]) for n in range(5)],
                  *[{"tag": "BUTTON", "label": f"部屋 {n} を選択", "visible": True} for n in range(20)]])
    seen, start = set(), 0
    while start is not None:
        view = page.page_state(queries=["部屋"], start_control=start)
        shown = {row["control_index"] for row in view["controls"]}
        assert shown - seen
        seen |= shown
        start = view["query_matches"][0]["next_control_index"]
    assert seen == set(range(1, 26))
