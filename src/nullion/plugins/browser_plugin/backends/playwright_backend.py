"""Browser plugin — Playwright headless backend.

Requires: pip install playwright && playwright install chromium
"""
from __future__ import annotations

import asyncio
import fnmatch
import logging
import os
import platform
import re
import unicodedata
from typing import Any

from nullion.plugins.browser_plugin.browser_observation import CONTROL_DOM, observed_control, wait_for_visible_text
from nullion.plugins.browser_plugin.backends.browser_controls import (
    PageOperations, _CLICK_TIMEOUT_MS,
    _active_combobox_option_click_script,
    _dom_click_script,
    _dom_type_element_function,
    _dom_type_field_by_target_function,
    _dom_type_script,
    _candidate_locators_for_target,
    _is_generic_field_target,
    _semantic_selector_for_target,
    _is_enabled_locator,
    _is_visible_locator,
    _locator_value_matches,
    _maybe_await,
    _selector_visible_editable_function,
)
from nullion.plugins.browser_plugin.browser_policy import BrowserPolicyViolation
from nullion.plugins.browser_plugin.own_pages import NO_ANSWER_MESSAGE, tab_refusal
from nullion.plugins.browser_plugin.browser_session import (
    BrowserScreenshotResult,
    auto_screenshot_uses_full_page,
    click_playwright_target,
    watch_new_playwright_pages,
)

try:
    from playwright.async_api import async_playwright, Browser, BrowserContext, Page
    _PLAYWRIGHT_AVAILABLE = True
except ImportError:
    _PLAYWRIGHT_AVAILABLE = False

try:
    from playwright_stealth import Stealth
    _STEALTH_AVAILABLE = True
except ImportError:
    Stealth = None  # type: ignore[assignment]
    _STEALTH_AVAILABLE = False


logger = logging.getLogger(__name__)
_TYPE_TEXT_TIMEOUT_MS = 3_000


def _require_playwright() -> None:
    if not _PLAYWRIGHT_AVAILABLE:
        raise RuntimeError(
            "Playwright is not installed. Run: pip install playwright && playwright install chromium"
        )


def _system_chromium_executable() -> str | None:
    """Return an installed Chromium-family executable for a clean fallback.

    Playwright's Python package and its downloaded browser cache have separate
    lifecycles.  Package upgrades or cache cleanup can therefore leave the
    adapter importable while ``chromium.launch()`` points at a missing binary.
    Reusing the browser discovery already used by the visible/CDP backend keeps
    the fallback cross-platform without attaching to a user's normal profile.
    """

    try:
        from nullion.plugins.browser_plugin.backends.auto_backend import _find_chrome

        executable = _find_chrome()
    except Exception:
        logger.debug("Could not discover a system Chromium executable", exc_info=True)
        return None
    return str(executable).strip() if executable else None


async def _launch_playwright_browser(chromium: Any, *, headless: bool) -> "Browser":
    """Launch bundled Chromium, falling back to an installed clean browser.

    ``executable_path`` still lets Playwright create an isolated temporary
    profile, so this does not read or reuse the user's signed-in browser state.
    """

    system_executable = _system_chromium_executable()
    bundled_executable = str(getattr(chromium, "executable_path", "") or "").strip()
    bundled_exists = bool(bundled_executable and os.path.isfile(bundled_executable))

    if bundled_executable and not bundled_exists and system_executable:
        logger.warning(
            "Playwright Chromium executable is missing; using installed browser executable %s",
            system_executable,
        )
        return await chromium.launch(headless=headless, executable_path=system_executable)

    try:
        return await chromium.launch(headless=headless)
    except Exception as bundled_error:
        if system_executable and os.path.abspath(system_executable) != os.path.abspath(bundled_executable or ""):
            logger.warning(
                "Playwright Chromium launch failed; retrying with installed browser executable %s",
                system_executable,
            )
            try:
                return await chromium.launch(headless=headless, executable_path=system_executable)
            except Exception as fallback_error:
                raise RuntimeError(
                    "No usable Chromium runtime could be launched. Reinstall the Playwright browser runtime "
                    "or configure NULLION_BROWSER_PATH to an installed Chrome, Chromium, Brave, or Edge executable."
                ) from fallback_error
        raise RuntimeError(
            "No usable Playwright Chromium runtime could be launched. Reinstall the Playwright browser runtime "
            "or configure NULLION_BROWSER_PATH to an installed Chrome, Chromium, Brave, or Edge executable."
        ) from bundled_error


def _context_user_agent(browser_version: str) -> str:
    """Return a UA aligned with the actual bundled Chromium build."""

    version = str(browser_version or "").strip() or "0.0.0.0"
    system = platform.system()
    if system == "Windows":
        platform_token = "Windows NT 10.0; Win64; x64"
    elif system == "Darwin":
        platform_token = "Macintosh; Intel Mac OS X 10_15_7"
    else:
        platform_token = "X11; Linux x86_64"
    return (
        f"Mozilla/5.0 ({platform_token}) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        f"Chrome/{version} Safari/537.36"
    )


def _navigator_platform() -> str:
    system = platform.system()
    if system == "Windows":
        return "Win32"
    if system == "Darwin":
        return "MacIntel"
    return "Linux x86_64"


def _stealth_context_manager(playwright_context_manager: Any) -> Any:
    if not _STEALTH_AVAILABLE or Stealth is None:
        logger.warning("playwright-stealth is not installed; continuing without headless stealth patches.")
        return playwright_context_manager
    return Stealth(navigator_platform_override=_navigator_platform()).use_async(playwright_context_manager)


async def _click_locator_with_fallback(locator, fallback_selector: str) -> None:
    original_error: BaseException | None = None
    try:
        await locator.click(timeout=_CLICK_TIMEOUT_MS)
        return
    except Exception as exc:
        original_error = exc
    try:
        await locator.click(force=True, timeout=_CLICK_TIMEOUT_MS)
        return
    except Exception as exc:
        original_error = original_error or exc
    try:
        await locator.dispatch_event("click", timeout=_CLICK_TIMEOUT_MS)
        return
    except Exception as exc:
        original_error = original_error or exc
    try:
        page = getattr(locator, "page", None)
        if page is not None:
            await page.evaluate(_dom_click_script(fallback_selector))
            return
    except Exception:
        pass
    if original_error is not None:
        raise original_error


async def _click_active_combobox_option(page: "Page", target: dict[str, Any]) -> bool:
    text = str(target.get("text") or target.get("name") or "").strip()
    if not text:
        return False
    try:
        return bool(await page.evaluate(_active_combobox_option_click_script(text)))
    except Exception:
        return False


async def _active_combobox_has_options(page: "Page") -> bool:
    try:
        return bool(await page.evaluate(
            """(() => {
                const active = document.activeElement;
                const controlled = active && (active.getAttribute('aria-controls') || active.getAttribute('aria-owns'));
                const root = controlled && document.getElementById(controlled);
                if (!root) return false;
                return [...root.querySelectorAll('*')].some((el) => {
                    const text = (el.innerText || el.textContent || '').trim();
                    return text && !!(el.offsetWidth || el.offsetHeight || el.getClientRects().length);
                });
            })()"""
        ))
    except Exception:
        return False


async def _type_text_with_dom_fallback(page: "Page", selector: str, text: str) -> None:
    visible_editable = await _selector_targets_visible_editable(page, selector)
    if visible_editable is False:
        raise RuntimeError("Selector does not point to a visible editable field.")
    original_error: BaseException | None = None
    try:
        await page.fill(selector, text, timeout=_TYPE_TEXT_TIMEOUT_MS)
        return
    except TypeError:
        try:
            await page.fill(selector, text)
            return
        except Exception as exc:
            original_error = exc
    except Exception as exc:
        original_error = exc
    locator = getattr(page, "locator", None)
    if callable(locator):
        try:
            await locator(selector).fill(text, force=True, timeout=_TYPE_TEXT_TIMEOUT_MS)
            return
        except Exception as exc:
            original_error = original_error or exc
        try:
            await locator(selector).evaluate(_dom_type_script(":scope", text))
            return
        except Exception as exc:
            original_error = original_error or exc
    try:
        await page.evaluate(_dom_type_script(selector, text))
        return
    except Exception:
        if original_error is not None:
            raise original_error
        raise


async def _type_locator_with_fallback(locator, fallback_selector: str, text: str) -> None:
    original_error: BaseException | None = None
    try:
        await locator.fill(text, timeout=_TYPE_TEXT_TIMEOUT_MS)
        return
    except Exception as exc:
        original_error = exc
    try:
        await locator.fill(text, force=True, timeout=_TYPE_TEXT_TIMEOUT_MS)
        return
    except Exception as exc:
        original_error = original_error or exc
    try:
        await locator.press_sequentially(text, timeout=_TYPE_TEXT_TIMEOUT_MS)
        return
    except Exception as exc:
        original_error = original_error or exc
    evaluate = getattr(locator, "evaluate", None)
    if callable(evaluate):
        try:
            await evaluate(_dom_type_element_function(), text, timeout=_TYPE_TEXT_TIMEOUT_MS)
            return
        except TypeError:
            try:
                await evaluate(_dom_type_element_function(), text)
                return
            except Exception as exc:
                original_error = original_error or exc
        except Exception as exc:
            original_error = original_error or exc
    try:
        page = getattr(locator, "page", None)
        if page is not None:
            await page.evaluate(_dom_type_script(fallback_selector, text))
            return
    except Exception:
        pass
    if original_error is not None:
        raise original_error


async def _is_editable_locator(locator: Any) -> bool:
    evaluate = getattr(locator, "evaluate", None)
    if not callable(evaluate):
        return True
    try:
        result = await _maybe_await(evaluate(
            """(el) => {
                if (!el) return false;
                const tag = (el.tagName || '').toLowerCase();
                const type = (el.getAttribute('type') || '').toLowerCase();
                return Boolean(
                    el.isContentEditable ||
                    tag === 'textarea' ||
                    tag === 'select' ||
                    el.getAttribute('role') === 'combobox' ||
                    el.getAttribute('contenteditable') === 'true' ||
                    (tag === 'input' && type !== 'hidden')
                );
            }""",
            timeout=500,
        ))
    except TypeError:
        try:
            result = await _maybe_await(evaluate(
                """(el) => {
                    if (!el) return false;
                    const tag = (el.tagName || '').toLowerCase();
                    const type = (el.getAttribute('type') || '').toLowerCase();
                    return Boolean(
                        el.isContentEditable ||
                        tag === 'textarea' ||
                        tag === 'select' ||
                        el.getAttribute('role') === 'combobox' ||
                        el.getAttribute('contenteditable') === 'true' ||
                        (tag === 'input' && type !== 'hidden')
                    );
                }"""
            ))
        except Exception:
            return True
    except Exception:
        return True
    return bool(result)


async def _type_field_with_dom_target(page: "Page", target: dict[str, Any], text: str) -> bool:
    try:
        result = await page.evaluate(_dom_type_field_by_target_function(), {"target": target, "text": text})
    except Exception:
        return False
    if not isinstance(result, dict) or not result.get("ok"):
        return False
    after = str(result.get("after") or "").strip()
    return bool(after) and (text.strip() in after or after in text.strip())


async def _selector_targets_visible_editable(page: "Page", selector: str) -> bool | None:
    try:
        result = await page.evaluate(_selector_visible_editable_function(), selector)
    except Exception:
        return None
    if result is None:
        return None
    return bool(result)


class PlaywrightBackend(PageOperations):
    """Headless Chromium backend via Playwright.

    One Page per session_id. Independent tasks use isolated browser contexts;
    explicitly related read tabs share their task's context.
    """

    BACKEND_NAME = "playwright"

    def __init__(self, *, headless: bool | None = None) -> None:
        _require_playwright()
        self._playwright = None
        self._browser: "Browser | None" = None
        self._pages: dict[str, "Page"] = {}
        self._contexts: dict[str, "BrowserContext"] = {}
        self._context_roots: dict[str, str] = {}
        self._lock = asyncio.Lock()
        self._headless = (
            os.environ.get("NULLION_BROWSER_HEADLESS", "true").lower() != "false"
            if headless is None else headless
        )

    async def _ensure_browser(self) -> "Browser":
        if self._browser is None or not self._browser.is_connected():
            playwright_context_manager: Any = async_playwright()
            if self._headless:
                playwright_context_manager = _stealth_context_manager(playwright_context_manager)
            pw = await playwright_context_manager.__aenter__()
            self._playwright = playwright_context_manager
            self._browser = await _launch_playwright_browser(pw.chromium, headless=self._headless)
        return self._browser

    def share_session_context(self, parent: str, child: str) -> None:
        root = self._context_roots.setdefault(parent, parent)
        if child in self._pages and self._context_roots.get(child) != root:
            raise ValueError("Cannot move an open browser tab to another task's context")
        self._context_roots[child] = root

    async def _get_page(self, session_id: str, *, leaving: bool = False) -> "Page":
        """The tab for the next step. `leaving` says that the step opens a new address, whatever the tab shows now."""
        async with self._lock:
            if session_id not in self._pages:
                root = self._context_roots.setdefault(session_id, session_id)
                ctx = self._contexts.get(root)
                if ctx is None:
                    browser = await self._ensure_browser()
                    ctx = await browser.new_context(user_agent=_context_user_agent(browser.version))
                    self._contexts[root] = ctx
                self._pages[session_id] = await ctx.new_page()
            page = self._pages[session_id]

        async def address():
            return str(getattr(page, "url", "") or "")

        # The check can wait for a slow local page. It must not hold up other tabs.
        if refusal := await tab_refusal(page, address):
            if refusal != NO_ANSWER_MESSAGE:  # After a slow answer, the task's work in this tab stays.
                await page.goto("about:blank")
            if not leaving:
                raise BrowserPolicyViolation(refusal)
        return page

    # ── BrowserBackend protocol ───────────────────────────────────────────────

    async def open(self, session_id: str) -> str:
        page = await self._get_page(session_id)
        try:
            await page.bring_to_front()
        except Exception:
            pass
        return f"Opened browser session {session_id}"

    async def navigate(self, session_id: str, url: str) -> str:
        from nullion.plugins.browser_plugin.browser_session import goto_with_settled_failure
        page = await self._get_page(session_id, leaving=True)
        response = await goto_with_settled_failure(page, url)
        status = response.status if response else 0
        return f"Navigated to {url} (status {status})"

    async def click_element(self, session_id: str, target: dict[str, Any], *, page=None) -> None:
        wait_for_navigation = page is None
        page = page if page is not None else await self._get_page(session_id)
        if _PLAYWRIGHT_AVAILABLE and isinstance(page, Page):
            await click_playwright_target(page, target, timeout_ms=_CLICK_TIMEOUT_MS,
                                          wait_for_navigation=wait_for_navigation)
            return
        if await _click_active_combobox_option(page, target):
            return
        original_error: BaseException | None = None
        for locator in await _candidate_locators_for_target(page, target):
            try:
                await _click_locator_with_fallback(locator, _semantic_selector_for_target(target))
                return
            except Exception as exc:
                original_error = original_error or exc
        if original_error is not None:
            raise original_error
        raise RuntimeError("No matching element found.")

    async def type_text(self, session_id: str, selector: str, text: str) -> None:
        page = await self._get_page(session_id)
        await _type_text_with_dom_fallback(page, selector, text)

    async def type_field(self, session_id: str, target: dict[str, Any], text: str) -> None:
        page = await self._get_page(session_id)
        original_error: BaseException | None = None
        unverified_success = False
        allow_unverified_success = not _is_generic_field_target(target)
        for locator in await _candidate_locators_for_target(page, target):
            try:
                if not await _is_enabled_locator(locator):
                    original_error = original_error or RuntimeError("Matching field is disabled.")
                    continue
                if not await _is_visible_locator(locator):
                    original_error = original_error or RuntimeError("Matching field is hidden.")
                    continue
                if not await _is_editable_locator(locator):
                    original_error = original_error or RuntimeError("Matching field is not editable.")
                    continue
                await _type_locator_with_fallback(locator, _semantic_selector_for_target(target), text)
                had_options = await _active_combobox_has_options(page)
                committed = await _click_active_combobox_option(page, {"text": text})
                if had_options and not committed:
                    raise RuntimeError("No compatible active combobox suggestion matched the typed text.")
                matches = await _locator_value_matches(locator, text)
                if matches is True:
                    return
                if matches is None and allow_unverified_success:
                    unverified_success = True
            except Exception as exc:
                original_error = original_error or exc
        if await _type_field_with_dom_target(page, target, text):
            return
        if unverified_success:
            return
        if original_error is not None:
            raise original_error
        raise RuntimeError("Typed text did not appear in any matching field.")

    async def _page_layout(self, page: "Page") -> dict[str, int]:
        layout = await page.evaluate(
            """() => {
                const doc = document.documentElement || {};
                const body = document.body || {};
                const viewportWidth = window.innerWidth || doc.clientWidth || 0;
                const viewportHeight = window.innerHeight || doc.clientHeight || 0;
                const documentWidth = Math.max(
                    doc.scrollWidth || 0,
                    body.scrollWidth || 0,
                    viewportWidth
                );
                const documentHeight = Math.max(
                    doc.scrollHeight || 0,
                    body.scrollHeight || 0,
                    viewportHeight
                );
                return { viewportWidth, viewportHeight, documentWidth, documentHeight };
            }"""
        )
        if not isinstance(layout, dict):
            return {}
        return {
            key: max(0, int(layout.get(key) or 0))
            for key in ("viewportWidth", "viewportHeight", "documentWidth", "documentHeight")
        }

    async def screenshot(self, session_id: str, mode: str = "auto") -> BrowserScreenshotResult:
        page = await self._get_page(session_id)
        from ..browser_session import DOCUMENT_CONTENT_SCRIPT
        has_document_content=None
        if getattr(page,'url',None)=='about:blank':
            try:
                value=await page.evaluate(DOCUMENT_CONTENT_SCRIPT)
                has_document_content=value if type(value) is bool else None
            except Exception:
                pass
        requested_mode = mode if mode in {"auto", "viewport", "full_page"} else "auto"
        layout = await self._page_layout(page)
        viewport_width = layout.get("viewportWidth")
        viewport_height = layout.get("viewportHeight")
        document_width = layout.get("documentWidth")
        document_height = layout.get("documentHeight")
        exceeds_viewport = bool(
            viewport_width
            and viewport_height
            and document_width
            and document_height
            and (document_width > viewport_width + 1 or document_height > viewport_height + 1)
        )
        full_page = requested_mode == "full_page" or (
            requested_mode == "auto"
            and auto_screenshot_uses_full_page(getattr(page, "url", None), exceeds_viewport)
        )
        data = await page.screenshot(type="png", full_page=full_page, timeout=8_000)
        try:
            page_title = await page.title()
        except Exception:
            page_title = None
        return BrowserScreenshotResult(
            data=data,
            mode="full_page" if full_page else "viewport",
            requested_mode=requested_mode,
            page_url=getattr(page, "url", None),
            page_title=page_title,
            viewport_width=viewport_width,
            viewport_height=viewport_height,
            document_width=document_width,
            document_height=document_height,
            is_clipped=not full_page and exceeds_viewport,
            has_document_content=has_document_content,
        )

    async def scroll(self, session_id: str, direction: str, amount: int) -> None:
        page = await self._get_page(session_id)
        delta_y = amount if direction == "down" else -amount
        await page.evaluate(f"window.scrollBy(0, {delta_y})")

    async def wait_for(
        self,
        session_id: str,
        selector: str | None,
        url_pattern: str | None,
        text: str | None,
        timeout: float,
    ) -> None:
        page = await self._get_page(session_id)
        timeout_ms = int(timeout * 1000)
        conditions: list[object] = []
        if selector:
            conditions.append(page.wait_for_selector(selector, timeout=timeout_ms))
        if url_pattern:
            conditions.append(page.wait_for_url(
                lambda url: fnmatch.fnmatchcase(str(url), url_pattern),
                timeout=timeout_ms, wait_until="commit",
            ))
        if text:
            conditions.append(wait_for_visible_text(page, text, timeout))
        if not conditions:
            await page.wait_for_load_state("networkidle", timeout=timeout_ms)
            return
        if len(conditions) == 1:
            await conditions[0]
            return
        tasks = [asyncio.create_task(condition) for condition in conditions if asyncio.iscoroutine(condition)]
        done, pending = await asyncio.wait(tasks, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
        for task in pending:
            task.cancel()
        if not done:
            raise TimeoutError("Timed out waiting for any browser condition.")
        first = next(iter(done))
        await first

    async def watch_new_pages(self, session_id: str, script: str):
        """Run this script first in every page that this tab opens, until the returned function is called."""
        return await watch_new_playwright_pages(await self._get_page(session_id), script)

    async def run_js(self, session_id: str, script: str) -> Any:
        page = await self._get_page(session_id)
        return await page.evaluate(script)

    async def select_native_option(self, session_id: str, element_id: str, expected_text: str, *, page=None):
        if not re.fullmatch(r"n-[0-9]+", element_id):
            return None
        page = page if page is not None else self._pages.get(session_id)
        if not _PLAYWRIGHT_AVAILABLE or not isinstance(page, Page) or page.is_closed():
            return None
        async with observed_control(page, element_id) as control:
            if control is None or not await control.is_visible():
                return None
            return await self._select_control(control, element_id, expected_text)

    @staticmethod
    async def _select_control(control, element_id, expected_text):
        state = await control.evaluate("""(select, id) => {
            """ + CONTROL_DOM + """
            if (!currentControl(select, id) || !select.matches('select:not([multiple])') || disabledControl(select) ||
                composedClosest(select, privateOrHidden) ||
                (select.checkVisibility && !select.checkVisibility({opacityProperty:true,visibilityProperty:true}))) {
                return null;
            }
            return {
                value: select.value,
                options: Array.from(select.options, option => ({
                    value: option.value, text: option.textContent, label: option.label,
                    disabled: option.matches(':disabled')
                }))
            };
        }""", element_id)
        if state is None or not await control.is_enabled():
            return None

        def exact(value):
            return " ".join(unicodedata.normalize("NFKC", value).split()).casefold()

        expected = exact(expected_text)
        options = state["options"]
        matches = [option for option in options
                   if expected in {exact(option["value"]), exact(option["text"]), exact(option["label"])}]
        result = {"element_id": element_id, "before_value": state["value"],
                  "options": [" ".join(option["text"].split()) for option in options[:12]],
                  "selection_driver": "playwright"}
        if len(matches) != 1:
            return {**result, "ok": False, "reason": "ambiguous_option" if matches else "no_compatible_option"}
        selected = matches[0]
        if sum(option["value"] == selected["value"] for option in options) != 1:
            return {**result, "ok": False, "reason": "ambiguous_option"}
        if selected["disabled"]:
            return {**result, "ok": False, "reason": "option_disabled"}
        values = await control.select_option(value=selected["value"], timeout=_CLICK_TIMEOUT_MS)
        receipt = await control.evaluate("""(select, id) => {
            """ + CONTROL_DOM + """
            return currentControl(select, id) ? [select.value, select.selectedOptions[0]?.label] : null;
        }""", element_id)
        if receipt is None:
            return {**result, "ok": True, "verified": False, "option_activated": True}
        after, label = receipt
        if values != [selected["value"]] or after != selected["value"] or label != selected["label"]:
            return {**result, "ok": False, "reason": "selection_not_committed", "after_value": after}
        return {**result, "ok": True, "verified": True, "after_value": after,
                "selected_text": " ".join(selected["label"].split())}

    async def post_saved_form(self, session_id, source_url, submission, option_value):
        from nullion.plugins.browser_plugin.browser_session import post_saved_browser_form

        return await post_saved_browser_form(await self._get_page(session_id), source_url, submission, option_value)

    async def start_action_observation(self, session_id: str):
        from nullion.plugins.browser_plugin.browser_observation import observe_playwright_network

        return observe_playwright_network(await self._get_page(session_id))

    async def close_session(self, session_id: str) -> bool:
        async with self._lock:
            page = self._pages.get(session_id)
            root = self._context_roots.get(session_id, session_id)
            context = self._contexts.get(root) if not any(
                key != session_id and value == root for key, value in self._context_roots.items()) else None
            if context is not None or page is not None:
                if context is not None:
                    await context.close()
                else:
                    await page.close()
                self._pages.pop(session_id, None)
                self._context_roots.pop(session_id, None)
                if context is not None:
                    self._contexts.pop(root, None)
                return True
        return False

    async def shutdown(self) -> None:
        for session_id in set(self._pages) | set(self._context_roots):
            await self.close_session(session_id)
        if self._browser:
            try:
                await self._browser.close()
            except Exception:
                pass
        if self._playwright:
            try:
                await self._playwright.__aexit__(None, None, None)
            except Exception:
                pass
