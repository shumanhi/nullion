"""Short-lived, tab-local observation of an interactive browser action."""
from __future__ import annotations

import asyncio
import json
from urllib.parse import urlsplit


DEFAULT_ACTION_OBSERVATION_SECONDS = 18
MAX_ACTION_OBSERVATION_SECONDS = 25
# Empty plans can observe a request, but have no page condition to wait for.
REQUEST_START_GRACE_SECONDS = 0.75
_RESOURCE_TYPES = {"document", "fetch", "xhr"}
ACTION_LANDMARK_KEYS = ("ready_selector", "ready_text", "ready_contains", "ready_value", "ready_url")
_PAGE_LANDMARK_STATE = """conditions => {
    let text;
    return conditions.map(({ready_selector, ready_text, ready_contains, ready_value, ready_url}) => {
        if (ready_url) {
            try {
                const current = new URL(location.href);
                const expected = new URL(ready_url, current.origin);
                if (!['http:', 'https:'].includes(expected.protocol)
                    || (ready_url.startsWith('/') && expected.origin !== current.origin)) return null;
                return current.href === expected.href ? [performance.timeOrigin, current.href] : null;
            } catch { return null; }
        }
        if (ready_text) {
            text ??= (document.body?.innerText || '').toLowerCase();
            return text.includes(ready_text.toLowerCase()) ? [performance.timeOrigin] : null;
        }
        try {
            const matches = [];
            for (const element of document.querySelectorAll(ready_selector)) {
                const box = element.getBoundingClientRect();
                if (!box.width || !box.height || getComputedStyle(element).visibility !== 'visible'
                    || (element.checkVisibility && !element.checkVisibility({
                        opacityProperty: true, visibilityProperty: true, contentVisibilityAuto: true,
                    }))) continue;
                const content = (element.innerText || element.textContent || '').trim();
                if (ready_contains && !content.toLocaleLowerCase().includes(ready_contains.toLocaleLowerCase())) continue;
                if (ready_value !== undefined && (!('value' in element) || String(element.value) !== ready_value)) continue;
                matches.push(ready_value === undefined ? content.slice(0, 600) : ready_value);
                if (matches.length === 8) break;
            }
            return matches.length ? [performance.timeOrigin, ...matches] : null;
        } catch {
            return null;
        }
    });
}"""
_FRESH_LANDMARK = """(current, before) => current.some((value, index) =>
    value && JSON.stringify(value) !== JSON.stringify(before[index]))"""


def _origin(url):
    try:
        parts = urlsplit(url)
    except ValueError:
        return None
    return parts.scheme.lower(), parts.netloc.lower()


class ActionNetworkObservation:
    """Report candidate traffic without retaining URLs, payloads or headers."""

    def __init__(self, page, url):
        self.evaluate = page.evaluate
        self.page = page
        self._origin = _origin(url)
        self._pending = {}
        self._started = asyncio.Event()
        self._settled = asyncio.Event()
        self._count = 0
        self._last_status = None
        self._last_failed = False
        self._detach = None
        self._network_available = False
        self._armed = False
        self._baseline = None

    def attach(self, detach):
        self._detach = detach
        self._network_available = True

    async def close(self):
        if self._detach is not None:
            detach = self._detach
            self._detach = None
            await detach()

    async def read_baseline(self, conditions):
        state = await self.evaluate(f"() => ({_PAGE_LANDMARK_STATE})({json.dumps(conditions)})")
        if isinstance(state, list) and len(state) == len(conditions):
            self._baseline = state

    def arm(self):
        self._armed = True

    def request(self, identity, url, resource_type):
        if not self._armed or not isinstance(resource_type, str) or resource_type.lower() not in _RESOURCE_TYPES:
            return
        if not isinstance(url, str) or _origin(url) != self._origin:
            return
        if identity not in self._pending and len(self._pending) < 32:
            self._pending[identity] = None
            self._count += 1
            self._started.set()
            self._settled.clear()

    def response(self, identity, status):
        if identity in self._pending and type(status) is int:
            self._pending[identity] = status

    def finished(self, identity, *, failed=False):
        if identity in self._pending:
            self._last_status = self._pending.pop(identity)
            self._last_failed = failed
            if not self._pending:
                self._settled.set()

    async def wait(self, timeout):
        if not self._network_available:
            return
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        try:
            await asyncio.wait_for(self._started.wait(), min(timeout, REQUEST_START_GRACE_SECONDS))
            await asyncio.wait_for(self._settled.wait(), max(0, deadline - loop.time()))
        except TimeoutError:
            pass

    def receipt(self):
        if not self._network_available:
            return {"status": "unavailable"}
        if not self._count:
            return {"status": "no_request_observed"}
        pending = tuple(self._pending.values())
        if pending:
            status = next((status for status in reversed(pending) if status is not None), None)
            if status is not None:
                return {"status": "response_received", "request_count": self._count, "http_status": status}
            return {"status": "request_pending", "request_count": self._count}
        status = "request_failed" if self._last_failed else "response_completed"
        receipt = {"status": status, "request_count": self._count}
        if self._last_status is not None:
            receipt["http_status"] = self._last_status
        return receipt

    async def wait_for_landmark(self, conditions, timeout):
        if self._baseline is None:
            return
        predicate = f"""() => ({_FRESH_LANDMARK})(
            ({_PAGE_LANDMARK_STATE})({json.dumps(conditions)}), {json.dumps(self._baseline)}
        )"""
        wait_for_function = getattr(self.page, "wait_for_function", None)
        if wait_for_function is not None:
            handle = await wait_for_function(predicate, timeout=max(1, int(timeout * 1000)))
            await handle.dispose()
            return
        # Raw CDP has no Playwright polling controller.
        async with asyncio.timeout(timeout):
            while not await self.evaluate(predicate):
                await asyncio.sleep(0.1)

    async def evaluate_snapshot(self, script, conditions):
        result = await self.evaluate(f"""() => ({{
            ...({script}), _action_landmarks: ({_PAGE_LANDMARK_STATE})({json.dumps(conditions)})
        }})""")
        landmarks = result.pop("_action_landmarks", None) if isinstance(result, dict) else None
        matched = None
        if self._baseline is not None and isinstance(landmarks, list):
            matched = next((condition for condition, before, after in zip(conditions, self._baseline, landmarks)
                            if after and after != before), None)
        return result, matched


def observe_playwright_network(page):
    observation = ActionNetworkObservation(page, page.url)

    def request_started(request):
        try:
            is_main_frame = request.frame == page.main_frame
        except Exception:  # Navigation before frame creation or service worker.
            is_main_frame = request.is_navigation_request()
        if is_main_frame:
            observation.request(id(request), request.url, request.resource_type)

    listeners = {
        "request": request_started,
        "response": lambda response: observation.response(id(response.request), response.status),
        "requestfinished": lambda request: observation.finished(id(request)),
        "requestfailed": lambda request: observation.finished(id(request), failed=True),
    }
    for event, listener in listeners.items():
        page.on(event, listener)

    async def detach():
        for event, listener in listeners.items():
            page.remove_listener(event, listener)

    observation.attach(detach)
    return observation
