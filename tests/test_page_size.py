"""Nullion's own tab gets room in a narrow window, and nothing else changes."""
import asyncio

import pytest
from playwright.async_api import Error as PlaywrightError

from nullion.plugins.browser_plugin.page_size import give_page_room


@pytest.mark.parametrize("window,changed", [
    ({"width": 500, "height": 375}, True), ({"width": 1236, "height": 1236}, False), ({"width": 1000, "height": 400}, False),
    ({}, False), (PlaywrightError("no window"), False)])
def test_only_a_narrow_window_gives_the_tab_another_size(window, changed):
    sent = []

    class Session:
        async def send(self, method, params=None):
            if method == "Browser.getWindowForTarget":
                if isinstance(window, Exception):
                    raise window
                return {"windowId": 1, "bounds": window}
            sent.append((method, params))

    asyncio.run(give_page_room(None, None, Session()))
    assert [method for method, _ in sent] == ["Emulation.setDeviceMetricsOverride"] * changed
    assert not sent or sent[0][1]["width"] >= 1000 and sent[0][1]["mobile"] is False


def test_a_tab_without_a_connection_of_its_own_stays_as_it_is():
    class Context:
        async def new_cdp_session(self, _page):
            raise PlaywrightError("closed")

    asyncio.run(give_page_room(Context(), None))
