"""A field's list answers the typed text a moment later. Until then it shows the list from before."""
import asyncio
import time

import pytest

from nullion.plugins.browser_plugin import browser_choice
from nullion.plugins.browser_plugin.browser_choice import settle_choice
from nullion.plugins.browser_plugin.crawl4ai_navigation import NavigationStep

pytestmark = pytest.mark.filterwarnings("ignore")


class Page:
    """A field whose site answers each text after ``delay`` seconds, passing through ``between``."""

    def __init__(self, first, answers, delay, between=None):
        self.shown, self.answers, self.delay, self.between = first, answers, delay, between
        self.typed, self.at, self.clicked = [], 0.0, []

    def type(self, text):
        self.before = self.options()
        self.typed.append(text)
        self.at = time.monotonic()

    def options(self):
        if not self.typed:
            return self.shown
        waited = time.monotonic() - self.at
        if waited >= self.delay:
            return self.answers.get(self.typed[-1], [])
        return self.between if self.between is not None and waited >= self.delay / 2 else self.before

    async def evaluate(self, script, argument=None):
        if script is browser_choice._FIELD_AFTER:
            return self.clicked[-1] if self.clicked else self.typed[-1]
        if self.clicked:
            return None
        return {"target": "field", "moved": False, "options": [{"target": name, "name": name} for name in self.options()]}


def settle(page, *texts):
    async def act(step):
        page.type(step.arguments[0]) if step.method == "fill" else page.clicked.append(step.target)

    async def wait(target, text):
        pass  # A list is already open, so the wait for a first list ends at once.

    page.type(texts[0])
    started = time.monotonic()
    out = asyncio.run(settle_choice(page, NavigationStep(target="field", method="fill", arguments=list(texts)), [], act=act, wait=wait))
    return out, time.monotonic() - started


@pytest.mark.parametrize("between", [None, []], ids=["old list stays", "list empties first"])
@pytest.mark.parametrize("delay", [0.2, 1.2])
def test_the_list_from_before_is_not_the_answer(delay, between):
    page = Page(["東京", "京都"], {"大阪 (KIX)": ["関西国際空港 大阪 (KIX)", "大阪 (ITM)"]}, delay, between)
    out, seconds = settle(page, "大阪 (KIX)")
    assert out["status"] == "chosen" and page.clicked == ["関西国際空港 大阪 (KIX)"]
    assert page.typed == ["大阪 (KIX)"] and seconds < delay + 1


def test_a_second_supplied_text_gets_its_own_answer():
    page = Page(["地図で選ぶ"], {"大阪, 日本 (KIX)": ["地図で選ぶ"], "KIX": ["大阪 (全空港)", "大阪, 日本 (KIX)", "地図で選ぶ"]}, 0.3)
    out, _ = settle(page, "大阪, 日本 (KIX)", "KIX")
    assert out["status"] == "chosen" and page.clicked == ["大阪, 日本 (KIX)"]


def test_a_list_without_a_match_goes_back_to_the_model_soon_after_it_settled():
    page = Page(["東京"], {"大阪": ["札幌", "福岡"]}, 0.3)
    out, seconds = settle(page, "大阪")
    assert out["status"] == "several_choices_or_no_match" and out["offered"] == ["札幌", "福岡"] and not page.clicked
    assert seconds < 1.6


def test_several_matches_are_still_no_choice():
    page = Page(["東京"], {"大阪": ["大阪 北", "大阪 南"]}, 0.3)
    out, _ = settle(page, "大阪")
    assert out["status"] == "several_choices_or_no_match" and not page.clicked


def test_a_list_that_never_changes_ends_the_wait():
    page = Page(["東京"], {"大阪": ["東京"]}, 0.1)
    out, seconds = settle(page, "大阪")
    assert out["offered"] == ["東京"] and seconds < browser_choice.OLD_LIST_SECONDS + 0.5


class Frames(Page):
    """A field whose list for each text changes at the given seconds."""

    def __init__(self, frames, stays_open=False):
        super().__init__([], {}, 0)
        self.frames, self.stays_open = frames, stays_open

    def options(self):
        waited = time.monotonic() - self.at if self.typed else 0
        return [names for at, names in self.frames.get(self.typed[-1] if self.typed else "", [(0, [])]) if at <= waited][-1]

    async def evaluate(self, script, argument=None):
        if script is not browser_choice._FIELD_AFTER and (self.options() is None or self.clicked and not self.stays_open):
            return None
        clicked, self.clicked = self.clicked, [] if script is not browser_choice._FIELD_AFTER else self.clicked
        try:
            return await super().evaluate(script, argument)
        finally:
            self.clicked = clicked


def settle_frames(frames, *texts, stays_open=False, requesting=None):
    page = Frames(frames, stays_open)

    async def act(step):
        page.type(step.arguments[0]) if step.method == "fill" else page.clicked.append(step.target)

    async def wait(target, text):
        pass

    async def run():
        page.type(texts[0])
        return await settle_choice(page, NavigationStep(target="field", method="fill", arguments=list(texts)), [],
                                   act=act, wait=wait, requesting=lambda: bool(requesting) and requesting(page))
    return asyncio.run(run()), page


NORTH, SOUTH = "大阪 北", "大阪 南"


@pytest.mark.parametrize("frames", [
    pytest.param([(0, ["東京"]), (0.3, [NORTH]), (0.45, [NORTH, SOUTH])], id="the new list arrives in parts"),
    pytest.param([(0, [NORTH, SOUTH]), (0.3, [NORTH]), (0.45, [NORTH, SOUTH])], id="one match only for a moment"),
    pytest.param([(0, [NORTH, "東京"]), (0.4, [NORTH, SOUTH])], id="the old list has one match"),
])
def test_a_match_in_a_list_that_still_changes_is_not_picked(frames):
    out, page = settle_frames({"大阪": frames}, "大阪")
    assert out["status"] == "several_choices_or_no_match" and not page.clicked
    assert out["offered"] == [NORTH, SOUTH]


def test_the_right_match_replaces_the_old_one():
    out, page = settle_frames({"大阪": [(0, [NORTH, "東京"]), (0.4, [SOUTH])]}, "大阪")
    assert page.clicked == [SOUTH]


def test_nothing_counts_while_the_site_still_has_to_answer():
    late = [(0, [NORTH]), (1.2, ["読み込み中"]), (1.4, [SOUTH])]
    out, page = settle_frames({"大阪": late}, "大阪", requesting=lambda page: time.monotonic() - page.at < 1.4)
    assert page.clicked == [SOUTH]


def test_an_answer_that_arrived_still_has_to_be_drawn():
    drawn_late = [(0, [NORTH, "東京"]), (1.0, [NORTH, SOUTH])]
    out, page = settle_frames({"大阪": drawn_late}, "大阪", requesting=lambda page: time.monotonic() - page.at < 0.85)
    assert out["status"] == "several_choices_or_no_match" and out["offered"] == [NORTH, SOUTH] and not page.clicked


def test_the_old_list_is_no_answer_when_the_time_ends_before_the_site_has_answered():
    out, page = settle_frames({"大阪": [(0, [NORTH, "東京"]), (3, [SOUTH])]}, "大阪", requesting=lambda page: True)
    assert out["status"] == "several_choices_or_no_match" and not page.clicked


def test_a_new_list_counts_when_a_request_never_ends():
    out, page = settle_frames({"大阪": [(0, ["東京"]), (0.4, [SOUTH])]}, "大阪", requesting=lambda page: True)
    assert page.clicked == [SOUTH]


def test_a_list_that_never_settles_is_no_choice():
    changing = [(step / 5, [NORTH, f"{step}"]) for step in range(60)]
    out, page = settle_frames({"大阪": changing}, "大阪")
    assert out["status"] == "several_choices_or_no_match" and not page.clicked


def test_a_field_that_accepts_the_text_while_waiting_is_left_alone():
    out, page = settle_frames({"大阪": [(0, ["東京"]), (0.3, None)]}, "大阪", "KIX")
    assert out is None and page.typed == ["大阪"] and not page.clicked


def test_only_a_new_option_is_chosen_after_the_first_one():
    out, page = settle_frames({"Berlin": [(0, ["Berlin", "Berlin Hbf"])]}, "Berlin", stays_open=True)
    assert page.clicked == ["Berlin"] and out["picked"] == ["Berlin"] and out["still_offered"] == ["Berlin Hbf"]


# Lists and the latest possible seconds of the answers, from two recorded runs on public sites.
UNITED = ["Miami, FL, US (All Airports)", "Miami, FL, US (MIA)", "Mianyang (MIG)", "Miami, FL, US (OPF)",
          "Miami, FL, US (EKW - MiamiCentral Rail Station)", "Not sure? You can also use our map"]
MAP = ["Not sure? You can also use our map"]


def test_recorded_lists_reach_the_choice_without_asking_the_model():
    out, page = settle_frames({"Miami, FL, US (MIA)": [(0, MAP)], "MIA": [(0, MAP), (1.2, UNITED)]}, "Miami, FL, US (MIA)", "MIA")
    assert page.clicked == ["Miami, FL, US (MIA)"]
    places = ["New York United States", "Tokyo Japan", "Boston United States"]
    out, page = settle_frames({"Pod 51, New York": [(0, places), (1.2, ["Pod 51 New York, New York, United States"])]},
                              "Pod 51, New York")
    assert page.clicked == ["Pod 51 New York, New York, United States"]
