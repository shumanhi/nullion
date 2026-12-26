import asyncio

import pytest

from nullion.plugins.browser_plugin.backends.cdp_backend import _RawCDPPage
from nullion.plugins.browser_plugin.browser_observation import ActionNetworkObservation


@pytest.mark.parametrize("observed", [False, True])
@pytest.mark.parametrize("backend_name", ["playwright", "cdp"])
def test_semantic_click_waits_for_navigation_unless_an_observer_owns_the_wait(monkeypatch, backend_name, observed):
    from nullion.plugins.browser_plugin.backends import cdp_backend, playwright_backend

    class Page:
        def locator(self, selector):
            return self

        def and_(self, other):
            return self

        async def click(self, *, timeout, no_wait_after):
            calls.append(no_wait_after)

    calls = []
    page = Page()
    module = playwright_backend if backend_name == "playwright" else cdp_backend
    backend = module.PlaywrightBackend() if backend_name == "playwright" else module.CDPBackend()

    async def get_page(session_id):
        return page

    monkeypatch.setattr(module, "Page", Page)
    monkeypatch.setattr(module, "_PLAYWRIGHT_AVAILABLE", True)
    monkeypatch.setattr(backend, "_get_page", get_page)
    asyncio.run(backend.click_element("s", {"selector": "button"}, page=page if observed else None))
    assert calls == [observed]


def test_raw_cdp_observation_catches_fast_response_and_detaches(monkeypatch):
    async def exercise():
        page = _RawCDPPage({"id": "target", "url": "https://source.invalid/start"})
        commands = []

        async def send(method, params=None, *, timeout):
            commands.append((method, params))
            if method == "Page.getFrameTree":
                return {"frameTree": {"frame": {"id": "main", "url": page.url}}}
            return {}

        monkeypatch.setattr(page._client, "send", send)
        observer = await page.start_action_observation()
        receive = page._client.network_observer
        receive("Network.requestWillBeSent", {"requestId": "before", "frameId": "main", "type": "XHR",
                                               "request": {"url": "https://source.invalid/earlier"}})
        observer.arm()
        for request_id, frame, kind, url in [
            ("child", "iframe", "XHR", "https://source.invalid/endpoint"),
            ("stylesheet", "main", "Stylesheet", "https://source.invalid/design"),
            ("external", "main", "XHR", "https://external.invalid/endpoint"),
            ("action", "main", "Fetch", "https://source.invalid/result?private=query"),
        ]:
            receive("Network.requestWillBeSent", {"requestId": request_id, "frameId": frame, "type": kind,
                                                   "request": {"url": url, "headers": {"Private": "value"}}})
        receive("Network.responseReceived", {"requestId": "action", "response": {"status": 200}})
        receive("Network.loadingFinished", {"requestId": "action"})

        await observer.wait(0.1)
        assert observer.receipt() == {"status": "response_completed", "request_count": 1, "http_status": 200}
        await observer.close()
        assert page._client.network_observer is None
        assert commands == [
            ("Page.getFrameTree", None), ("Network.enable", {"maxPostDataSize": 0}), ("Network.disable", None),
        ]

        next_observer = await page.start_action_observation()
        await next_observer.wait(0.02)
        assert next_observer.receipt() == {"status": "no_request_observed"}
        await next_observer.close()

    asyncio.run(exercise())


def test_raw_cdp_keeps_the_tab_pinned_if_network_subscription_fails(monkeypatch):
    async def exercise():
        page = _RawCDPPage({"id": "target", "url": "https://source.invalid/form"})

        async def send(method, params=None, *, timeout):
            if method == "Page.getFrameTree":
                return {"frameTree": {"frame": {"id": "main", "url": page.url}}}
            raise TimeoutError

        monkeypatch.setattr(page._client, "send", send)
        observation = await page.start_action_observation()
        assert observation.page is page
        assert observation.receipt() == {"status": "unavailable"}
        await observation.close()

    asyncio.run(exercise())


def test_action_snapshot_needs_fresh_landmark_in_its_own_capture():
    async def exercise():
        stale = {"ready_selector": ".previous"}
        visible = {"ready_text": "空き枠なし"}
        path = "https://source.invalid/result"
        payloads = iter([
            [[[1, "前回の検索"], None], [1, "/result", 10]],
            {"url": path, "_action_landmarks": [[1, "前回の検索"], None]},
            {"url": path, "_action_landmarks": [[1, "前回の検索"], [1]]},
        ])

        class Page:
            async def evaluate(self, script):
                return next(payloads)

        observer = ActionNetworkObservation(Page(), path)
        conditions = [stale, visible]
        await observer.read_baseline(conditions)
        assert await observer.evaluate_snapshot("({})", conditions) == ({"url": path}, None)
        assert await observer.evaluate_snapshot("({})", conditions) == ({"url": path}, visible)

    asyncio.run(exercise())


def test_cancellation_during_listener_setup_prevents_click():
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_session import BrowserSessionPool
    from nullion.plugins.browser_plugin.browser_tools import BrowserTools
    from nullion.tools import ToolInvocation, tool_execution_cancellation_scope

    cancelled = False
    clicks = []

    class Page:
        async def evaluate(self, script):
            nonlocal cancelled
            cancelled = True
            return [None]

    class Backend:
        async def start_action_observation(self, session_id):
            return ActionNetworkObservation(Page(), "https://source.invalid/form")

        async def click(self, session_id, selector, **kwargs):
            clicks.append(selector)

    browser = BrowserTools(Backend(), BrowserSessionPool(), BrowserPolicy())
    with tool_execution_cancellation_scope(lambda: cancelled):
        result = browser.browser_click(ToolInvocation(
            "cancel", "browser_click", "tester",
            {"session_id": "form", "selector": "button", "observe_after": {"ready_selector": ".result"}},
        ))
    assert result.status == "failed" and result.output["reason"] == "request_cancelled"
    assert result.output["executed"] is False and not clicks
