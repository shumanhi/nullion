"""Browser plugin — session pool and BrowserSession dataclass."""
from __future__ import annotations

import asyncio
import uuid
from dataclasses import dataclass, field
from typing import Any, Protocol
from urllib.parse import urlsplit

DOCUMENT_CONTENT_SCRIPT = "Boolean(document.body && (document.body.childElementCount || document.body.textContent.trim() || (document.body.getAttribute('style') || '').trim() || document.styleSheets.length))"


async def post_saved_browser_form(page, source_url, submission, option_value):
    """Send one operator-bound form in the browser's existing cookie context."""
    request = getattr(page, "request", None)
    if request is None:
        return {"reason": "submission_transport_unavailable", "not_dispatched": True}
    if page.url != source_url:
        return {"reason": "source_url_changed", "not_dispatched": True}
    origin = urlsplit(source_url)
    response = await request.post(
        submission.url,
        form={**submission.fields, submission.option_field: option_value},
        headers={"Origin": f"{origin.scheme}://{origin.netloc}", "Referer": source_url,
                 "X-Requested-With": "XMLHttpRequest"},
        timeout=12_000, max_redirects=0, max_retries=0,
    )
    try:
        evidence = {"http_status": response.status}
        if not response.ok:
            return {**evidence, "reason": "submission_http_error"}
        try:
            payload = await response.json()
        except ValueError:
            return {**evidence, "reason": "submission_response_unrecognized"}
        actual = payload.get(submission.success_field) if isinstance(payload, dict) else None
        if type(actual) is not type(submission.success_value) or actual != submission.success_value:
            return {**evidence, "reason": "submission_not_acknowledged"}
        return {**evidence, "confirmed": True}
    finally:
        await response.dispose()


async def goto_with_settled_failure(page, url):
    """Observe the error document's commit before allowing another navigation.

    Chromium can reject goto before its native error redirect commits. Starting
    a fallback immediately lets that redirect abort the next successful URL.
    Register before goto so an early DOM event cannot be missed. No retries,
    new tabs, fixed sleeps or changes to the browser profile are involved.
    """
    loaded = asyncio.get_running_loop().create_future()
    def completed(*_):
        if not loaded.done():
            loaded.set_result(None)
    on = getattr(page, 'on', None)
    remove = getattr(page, 'remove_listener', None)
    observing = callable(on) and callable(remove)
    if observing:
        on('domcontentloaded', completed)
    try:
        return await page.goto(url, wait_until='domcontentloaded', timeout=30_000)
    except Exception:
        if observing:
            try:
                await asyncio.wait_for(loaded, timeout=1)
            except TimeoutError:
                pass  # Aborted/download navigations may have no error document.
        raise
    finally:
        if observing:
            remove('domcontentloaded', completed)
        if not loaded.done():
            loaded.cancel()


@dataclass(frozen=True)
class BrowserScreenshotResult:
    data: bytes
    mode: str
    requested_mode: str
    page_url: str | None = None
    page_title: str | None = None
    viewport_width: int | None = None
    viewport_height: int | None = None
    document_width: int | None = None
    document_height: int | None = None
    is_clipped: bool = False
    has_document_content: bool | None = None


def auto_screenshot_uses_full_page(current_url: str | None, exceeds_viewport: bool) -> bool:
    """Choose full-page capture for local/document artifacts, not normal websites."""

    if not exceeds_viewport:
        return False
    scheme = urlsplit(str(current_url or "")).scheme.lower()
    return scheme not in {"http", "https"}


class BrowserBackend(Protocol):
    """Minimal interface that Playwright and CDP backends both satisfy."""

    async def open(self, session_id: str) -> str: ...
    async def navigate(self, session_id: str, url: str) -> str: ...
    async def click(self, session_id: str, selector: str) -> None: ...
    async def click_element(self, session_id: str, target: dict[str, Any]) -> None: ...
    async def type_text(self, session_id: str, selector: str, text: str) -> None: ...
    async def type_field(self, session_id: str, target: dict[str, Any], text: str) -> None: ...
    async def extract_text(self, session_id: str, selector: str | None) -> str: ...
    async def screenshot(self, session_id: str, mode: str = "auto") -> BrowserScreenshotResult: ...
    async def scroll(self, session_id: str, direction: str, amount: int) -> None: ...
    async def wait_for(
        self,
        session_id: str,
        selector: str | None,
        url_pattern: str | None,
        text: str | None,
        timeout: float,
    ) -> None: ...
    async def find(self, session_id: str, selector: str) -> list[dict[str, str]]: ...
    async def run_js(self, session_id: str, script: str) -> Any: ...
    async def close_session(self, session_id: str) -> None: ...
    async def shutdown(self) -> None: ...


@dataclass
class BrowserSession:
    session_id: str
    backend_name: str
    created_at: float
    metadata: dict[str, Any] = field(default_factory=dict)


class BrowserSessionPool:
    """Tracks open browser sessions keyed by session_id."""

    def __init__(self) -> None:
        self._sessions: dict[str, BrowserSession] = {}
        self._lock = asyncio.Lock()

    async def create(self, backend_name: str) -> str:
        session_id = str(uuid.uuid4())[:8]
        import time
        async with self._lock:
            self._sessions[session_id] = BrowserSession(
                session_id=session_id,
                backend_name=backend_name,
                created_at=time.time(),
            )
        return session_id

    async def get(self, session_id: str) -> BrowserSession | None:
        async with self._lock:
            return self._sessions.get(session_id)

    async def remove(self, session_id: str) -> bool:
        async with self._lock:
            return self._sessions.pop(session_id, None) is not None

    def list_sessions(self) -> list[BrowserSession]:
        return list(self._sessions.values())


class BrowserTargetError(RuntimeError):
    """A browser target could not be resolved before an action was dispatched."""

    def __init__(self, reason: str):
        super().__init__(reason.replace("_", " "))
        self.reason = reason


async def watch_new_playwright_pages(page, script):
    """Run this script first in every page that this tab opens, until the returned function is called."""
    session = await page.context.new_cdp_session(page)
    try:
        await session.send("Page.enable")
        await session.send("Page.addScriptToEvaluateOnNewDocument", {"source": script})
    except BaseException:
        await session.detach()
        raise
    # The script belongs to this connection and ends with it.
    return session.detach


async def click_playwright_target(page, target, *, timeout_ms: int, wait_for_navigation: bool) -> None:
    """Resolve at action time so hydration and delayed DOM insertion can complete."""
    selector, label, placeholder, role, name, text = (
        str(target.get(key) or "").strip() for key in ("selector", "label", "placeholder", "role", "name", "text")
    )
    if selector:
        locator = page.locator(selector)
    elif label:
        locator = page.get_by_label(label, exact=True)
    elif placeholder:
        locator = page.get_by_placeholder(placeholder, exact=True)
    elif role:
        locator = page.get_by_role(role, **({"name": name or text, "exact": True} if name or text else {}))
    elif name or text:
        locator = page.get_by_text(text or name, exact=True)
    else:
        raise BrowserTargetError("missing_target")
    await locator.and_(page.locator(":visible")).click(timeout=timeout_ms, no_wait_after=not wait_for_navigation)
