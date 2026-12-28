"""Pages that rebuild themselves after they open, and menus that fill the first view of a page."""
import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest

from nullion.plugins.browser_plugin import adaptive_browser
from nullion.plugins.browser_plugin.browser_use_adapter import PageEvidence, _menu_lines
from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
from nullion.plugins.browser_plugin.crawl4ai_navigation import NavigationStep


def _capture(*names, url="https://example.org/", first=1, **fields):
    return {"url": url, "actions": [{"target": f"n{number}", "kind": "textbox", "name": name, "editable": True, **fields}
                                    for number, name in enumerate(names, first)]}


ONE = _capture("検索")


@pytest.mark.parametrize("alive,before,fresh,target", [
    (True, ONE, _capture("検索", first=7), "n1"),
    (False, ONE, _capture("地図", "検索", first=7), "n8"),
    (False, ONE, _capture("検索", "検索", first=7), "n1"),
    (False, _capture("数量", "数量"), _capture("数量", first=7), "n1"),
    (False, _capture("数量", record=("r1", "赤い靴")), _capture("数量", first=7, record=("r2", "青い靴")), "n1"),
    (False, _capture("16", under="一月"), _capture("16", first=7, under="二月"), "n1"),
    (False, ONE, _capture("検索", url="https://example.org/other", first=7), "n1"),
    (False, ONE, None, "n1"),
])
@pytest.mark.parametrize("method", ["fill", "click", "press"])
def test_only_typing_moves_to_the_same_field_of_a_rebuilt_page(monkeypatch, alive, before, fresh, target, method):
    async def connected(_script):
        return alive

    @asynccontextmanager
    async def control(_page, _target):
        yield SimpleNamespace(evaluate=connected)

    async def capture(_previous):
        if fresh is None:
            raise adaptive_browser._PageCaptureError
        return fresh

    monkeypatch.setattr(adaptive_browser, "observed_control", control)
    action, current = asyncio.run(adaptive_browser._same_field(
        None, NavigationStep(target="n1", method=method, arguments=["Enter"]), before, capture))
    moved = method == "fill" and target == "n8"
    assert action.target == ("n8" if moved else "n1") and current is (fresh if moved else before)


HOURS = [f"{hour}時" for hour in range(24)]
MENU = {"tag": "SELECT", "options": [{"text": hour, "value": hour} for hour in HOURS]}


def test_the_options_of_a_closed_menu_leave_the_page_text_but_keep_every_line_number():
    lines = ["東京", "", *HOURS, "19時", "2名", "検索"]
    hidden = _menu_lines(lines, [MENU])
    assert hidden == set(range(2, 26))
    evidence = PageEvidence("web:test", BrowserPolicy())
    evidence.pages.append({"source_id": 0, "url": "https://example.org/", "title": "", "visible_text": "\n".join(lines),
                           "text_lines": lines, "menu_lines": hidden, "controls": [MENU]})
    shown = evidence.page_state()["text_lines"]
    assert [(row["index"], row["text"]) for row in shown] == [(0, "東京"), (26, "19時"), (27, "2名"), (28, "検索")]


def test_the_options_of_a_closed_menu_are_no_results_that_still_have_to_be_read():
    lines = ["東京", *HOURS, "店A", "19時", "店B", "20時", "店C", "21時"]
    evidence = PageEvidence("web:test", BrowserPolicy())
    evidence.pages.append({"source_id": 0, "url": "https://example.org/", "title": "", "visible_text": "\n".join(lines),
                           "text_lines": lines, "menu_lines": _menu_lines(lines, [MENU]), "controls": [MENU]})
    evidence.observations.append({"label": "時刻", "value": "19時", "source_id": 0, "semantic_role": "attribute", "text_selection": {"start_line": 26, "end_line": 26}})
    evidence._lines_reviewed[0] = {0, *range(25, 31)}
    assert [row for row in evidence.listings() if "next_unread_line" in row] == []
    evidence._lines_reviewed[0] = {0, *range(25, 29)}
    assert [row["next_unread_line"] for row in evidence.listings()] == [30]


def test_the_options_of_a_closed_menu_are_no_results_that_still_have_to_be_read():
    lines = ["東京", *HOURS, "店A", "19時", "店B", "20時", "店C", "21時"]
    evidence = PageEvidence("web:test", BrowserPolicy())
    evidence.pages.append({"source_id": 0, "url": "https://example.org/", "title": "", "visible_text": "\n".join(lines),
                           "text_lines": lines, "menu_lines": _menu_lines(lines, [MENU]), "controls": [MENU]})
    evidence.observations.append({"label": "時刻", "value": "19時", "source_id": 0, "semantic_role": "attribute", "text_selection": {"start_line": 26, "end_line": 26}})
    evidence._lines_reviewed[0] = {0, *range(25, 31)}
    assert [row for row in evidence.listings() if "next_unread_line" in row] == []
    evidence._lines_reviewed[0] = {0, *range(25, 29)}
    assert [row["next_unread_line"] for row in evidence.listings()] == [30]


def test_the_options_of_a_closed_menu_are_no_results_that_still_have_to_be_read():
    lines = ["東京", *HOURS, "店A", "19時", "店B", "20時", "店C", "21時"]
    evidence = PageEvidence("web:test", BrowserPolicy())
    evidence.pages.append({"source_id": 0, "url": "https://example.org/", "title": "", "visible_text": "\n".join(lines),
                           "text_lines": lines, "menu_lines": _menu_lines(lines, [MENU]), "controls": [MENU]})
    evidence.observations.append({"label": "時刻", "value": "19時", "source_id": 0, "semantic_role": "attribute", "text_selection": {"start_line": 26, "end_line": 26}})
    evidence._lines_reviewed[0] = {0, *range(25, 31)}
    assert [row for row in evidence.listings() if "next_unread_line" in row] == []
    evidence._lines_reviewed[0] = {0, *range(25, 29)}
    assert [row["next_unread_line"] for row in evidence.listings()] == [30]


def test_the_options_of_a_closed_menu_are_no_results_that_still_have_to_be_read():
    lines = ["東京", *HOURS, "店A", "19時", "店B", "20時", "店C", "21時"]
    evidence = PageEvidence("web:test", BrowserPolicy())
    evidence.pages.append({"source_id": 0, "url": "https://example.org/", "title": "", "visible_text": "\n".join(lines),
                           "text_lines": lines, "menu_lines": _menu_lines(lines, [MENU]), "controls": [MENU]})
    evidence.observations.append({"label": "時刻", "value": "19時", "source_id": 0, "semantic_role": "attribute", "text_selection": {"start_line": 26, "end_line": 26}})
    evidence._lines_reviewed[0] = {0, *range(25, 31)}
    assert [row for row in evidence.listings() if "next_unread_line" in row] == []
    evidence._lines_reviewed[0] = {0, *range(25, 29)}
    assert [row["next_unread_line"] for row in evidence.listings()] == [30]


def test_the_options_of_a_closed_menu_are_no_results_that_still_have_to_be_read():
    lines = ["東京", *HOURS, "店A", "19時", "店B", "20時", "店C", "21時"]
    evidence = PageEvidence("web:test", BrowserPolicy())
    evidence.pages.append({"source_id": 0, "url": "https://example.org/", "title": "", "visible_text": "\n".join(lines),
                           "text_lines": lines, "menu_lines": _menu_lines(lines, [MENU]), "controls": [MENU]})
    evidence.observations.append({"label": "時刻", "value": "19時", "source_id": 0, "semantic_role": "attribute", "text_selection": {"start_line": 26, "end_line": 26}})
    evidence._lines_reviewed[0] = {0, *range(25, 31)}
    assert [row for row in evidence.listings() if "next_unread_line" in row] == []
    evidence._lines_reviewed[0] = {0, *range(25, 29)}
    assert [row["next_unread_line"] for row in evidence.listings()] == [30]


@pytest.mark.parametrize("lines,controls", [
    (HOURS[:10], [MENU]),
    (HOURS, [{**MENU, "tag": "UL"}]),
    (["小", "中", "大"], [{"tag": "SELECT", "options": [{"text": "小"}, {"text": "中"}, {"text": "大"}]}]),
])
def test_text_that_is_not_a_whole_menu_stays(lines, controls):
    assert _menu_lines(lines, controls) == set()


class _MovingPage:
    """A page that the site replaces a few times while it is being read."""

    def __init__(self, moves, closed=False):
        self.moves, self.closed, self.reads = moves, closed, 0

    def is_closed(self):
        return self.closed

    async def evaluate(self, _script, _options=None):
        from playwright.async_api import Error

        self.reads += 1
        if self.reads <= self.moves:
            raise Error("Execution context was destroyed, most likely because of a navigation")
        return {"url": "https://example.org/", "text": "検索", "actions": []}


@pytest.mark.parametrize("moves,closed,limit,reads", [(0, False, 8, 1), (4, False, 8, 5), (9, False, 0, None), (9, True, 8, None)])
def test_a_page_that_moves_on_is_read_until_one_stays(monkeypatch, moves, closed, limit, reads):
    async def at_once(*_args, **_options):
        return None

    monkeypatch.setattr(adaptive_browser, "wait_for_document", at_once)
    monkeypatch.setattr(adaptive_browser.asyncio, "sleep", at_once)
    monkeypatch.setattr(adaptive_browser, "REPLACED_PAGE_SECONDS", limit)
    page = _MovingPage(moves, closed)
    if reads is None:
        with pytest.raises(adaptive_browser._PageCaptureError):
            asyncio.run(adaptive_browser._capture_ready_page(page, controls=True))
        assert page.reads == 1
    else:
        assert asyncio.run(adaptive_browser._capture_ready_page(page, controls=True))["text"] == "検索"
        assert page.reads == reads


def test_a_page_that_is_empty_before_it_moves_on_is_read_again(monkeypatch):
    from playwright.async_api import Error

    async def at_once(*_args, **_options):
        return None

    answers = ["", Error("Execution context was destroyed"), "検索"]

    class Page(_MovingPage):
        async def evaluate(self, _script, _options=None):
            answer = answers.pop(0)
            if isinstance(answer, Error):
                raise answer
            return {"url": "https://example.org/", "text": answer, "actions": []}

    monkeypatch.setattr(adaptive_browser, "wait_for_document", at_once)
    monkeypatch.setattr(adaptive_browser, "_wait_for_first_text", at_once)
    monkeypatch.setattr(adaptive_browser.asyncio, "sleep", at_once)
    assert asyncio.run(adaptive_browser._capture_ready_page(Page(0), controls=True))["text"] == "検索"


def test_the_saved_reason_never_repeats_what_a_page_wrote():
    from playwright.async_api import Error

    assert adaptive_browser._browser_reason(Error("Page.evaluate: Error: Ana lives at example.org\nCall log: Ana")) == "Error"
    assert adaptive_browser._browser_reason(Error(
        "Page.evaluate: Execution context was destroyed, most likely because of Ana")) == "Execution context was destroyed"
