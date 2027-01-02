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


def _observed(steps):
    """An observation whose page sends these requests: (start, end) in seconds after the press."""
    from types import SimpleNamespace

    watch = ActionNetworkObservation(SimpleNamespace(evaluate=None), "https://source.invalid/list")
    watch.attach(None)
    watch.arm()

    async def send():
        async def one(number, start, end):
            await asyncio.sleep(start)
            watch.request(number, "https://source.invalid/data", "fetch")
            await asyncio.sleep(end - start)
            watch.finished(number)
        await asyncio.gather(*(one(number, *times) for number, times in enumerate(steps)))

    return watch, send


def _waited(steps, timeout):
    async def exercise():
        watch, send = _observed(steps)
        sending = asyncio.create_task(send())
        started = asyncio.get_running_loop().time()
        await watch.wait(timeout)
        waited, status = asyncio.get_running_loop().time() - started, watch.receipt()
        sending.cancel()
        return waited, status["status"], status.get("request_count")

    return asyncio.run(exercise())


def test_a_list_that_asks_for_its_rows_after_the_first_answer_is_waited_for():
    waited, status, count = _waited([(0, .1), (.25, .6), (.8, 1.1)], 6)
    assert (status, count) == ("response_completed", 3) and waited < 2


def test_waiting_ends_soon_after_the_last_answer_and_always_at_its_limit():
    assert _waited([(0, .1)], 6)[0] < 1
    assert _waited([(0, 5)], .5)[0] < .8
    assert _waited([(n * .2, n * .2 + .1) for n in range(20)], 1)[0] < 1.3


def test_a_page_that_never_stops_asking_is_left_soon_after_its_first_answer(monkeypatch):
    from nullion.plugins.browser_plugin import browser_observation

    monkeypatch.setattr(browser_observation, "MORE_PARTS_SECONDS", .6)
    assert _waited([(0, .1), (.2, 30)], 18)[0] < 1.2
    assert _waited([(n * .3, n * .3 + .1) for n in range(40)], 18)[0] < 1.2
    assert _waited([(0, 1.5)], 18)[0] > 1.5  # The first answer keeps the whole time.


def test_a_request_held_for_a_check_does_not_use_up_the_time_of_the_page():
    from types import SimpleNamespace

    from nullion.plugins.browser_plugin.adaptive_browser import _Visit

    waits, open_checks = [], [True, True, False]

    async def wait(timeout): waits.append(timeout)

    async def judged(): return open_checks.pop(0)

    visit = _Visit.__new__(_Visit)
    visit.tabs = SimpleNamespace(sent=SimpleNamespace(judged=judged))
    asyncio.run(visit._page_answered(SimpleNamespace(wait=wait)))
    assert waits == [6, 6, 6]
