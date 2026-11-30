"""Browser plugin — CDP (attach to existing Chrome/Brave) backend.

Connects to a browser that was launched with --remote-debugging-port=9222.

Requires: pip install playwright  (uses Playwright's CDP support)

To launch Chrome with CDP enabled:
    /Applications/Google Chrome.app/Contents/MacOS/Google Chrome \
        --remote-debugging-port=9222 --no-first-run

Set NULLION_BROWSER_CDP_URL=http://127.0.0.1:9222
"""
from __future__ import annotations

import asyncio
import base64
import fnmatch
import json
import os
import re
from types import SimpleNamespace
from typing import Any
from urllib.request import Request, urlopen
from urllib.parse import quote, urlencode, urlparse, urlunparse

from nullion.plugins.browser_plugin.browser_config import DEFAULT_AGENT_BROWSER_SESSION_ID
from nullion.plugins.browser_plugin.browser_session import (
    BrowserScreenshotResult,
    BrowserTargetError,
    auto_screenshot_uses_full_page,
    click_playwright_target,
)

try:
    from playwright.async_api import async_playwright, CDPSession, Browser, Page
    _PLAYWRIGHT_AVAILABLE = True
except ImportError:
    _PLAYWRIGHT_AVAILABLE = False


DEFAULT_CDP_URL = "http://127.0.0.1:9222"
_TYPE_TEXT_TIMEOUT_MS = 3_000
_CLICK_TIMEOUT_MS = 5_000


def _require_playwright() -> None:
    if not _PLAYWRIGHT_AVAILABLE:
        raise RuntimeError(
            "Playwright is not installed. Run: pip install playwright"
        )


def _page_url(page: object) -> str:
    try:
        return str(getattr(page, "url", "") or "").strip()
    except Exception:
        return ""


def cdp_endpoint_port(url: str) -> int:
    """Respect explicit URL protocol defaults; bare CDP keeps its local port."""
    parsed = urlparse(url)
    return parsed.port or {'http': 80, 'https': 443, 'ws': 80, 'wss': 443}.get(parsed.scheme, 9222)


def normalized_cdp_url(raw_url: str | None = None) -> str:
    """Use IPv4 loopback for local CDP to avoid localhost resolving to ::1."""
    from nullion.plugins.browser_plugin.browser_config import shared_browser_cdp_url
    url = (raw_url or shared_browser_cdp_url() or DEFAULT_CDP_URL).strip()
    if not url:
        return DEFAULT_CDP_URL
    parsed = urlparse(url)
    if parsed.hostname in {"localhost", "::1"}:
        port = cdp_endpoint_port(url)
        netloc = f"127.0.0.1:{port}"
        return urlunparse(parsed._replace(netloc=netloc))
    return url


def _json_url(cdp_url: str, path: str) -> str:
    return f"{cdp_url.rstrip('/')}/{path.lstrip('/')}"


def _read_json_url(url: str) -> object:
    request = Request(url, headers={"Accept": "application/json"})
    with urlopen(request, timeout=5) as response:
        return json.loads(response.read().decode("utf-8"))


def _cdp_targets(cdp_url: str) -> list[dict[str, object]]:
    payload = _read_json_url(_json_url(cdp_url, "/json/list"))
    return [item for item in payload if isinstance(item, dict)] if isinstance(payload, list) else []


async def _async_cdp_targets(cdp_url: str) -> list[dict[str, object]]:
    return await asyncio.to_thread(_cdp_targets, cdp_url)


async def _async_new_cdp_target(cdp_url: str) -> dict[str, object] | None:
    def create() -> dict[str, object] | None:
        request = Request(_json_url(cdp_url, "/json/new?about:blank"), method="PUT")
        try:
            with urlopen(request, timeout=5) as response:
                payload = json.loads(response.read().decode("utf-8"))
        except Exception:
            return None
        return payload if isinstance(payload, dict) else None

    return await asyncio.to_thread(create)


async def _async_close_cdp_target(cdp_url: str, target_id: str) -> bool:
    """Close a raw-CDP target instead of merely detaching its websocket."""

    normalized_target_id = str(target_id or "").strip()
    if not normalized_target_id:
        return False

    def close() -> bool:
        request = Request(
            _json_url(cdp_url, f"/json/close/{quote(normalized_target_id, safe='')}"),
            headers={"Accept": "application/json, text/plain"},
        )
        try:
            with urlopen(request, timeout=5) as response:
                return int(getattr(response, "status", 200) or 200) < 400
        except Exception:
            return False

    return await asyncio.to_thread(close)


async def _async_page_targets_or_new(cdp_url: str) -> list[dict[str, object]]:
    targets = [
        target
        for target in await _async_cdp_targets(cdp_url)
        if str(target.get("type") or "") == "page"
    ]
    if targets:
        return targets
    target = await _async_new_cdp_target(cdp_url)
    if target and str(target.get("type") or "") == "page":
        owned_target = dict(target)
        owned_target["_nullion_owned_target"] = True
        return [owned_target]
    return []


def _dom_type_script(selector: str, text: str) -> str:
    return (
        "(() => {"
        f" const el = document.querySelector({json.dumps(selector)});"
        f" const text = {json.dumps(text)};"
        " if (!el) throw new Error(`selector not found: ${selector}`);"
        " const style = window.getComputedStyle(el);"
        " const rect = el.getBoundingClientRect();"
        " const visible = style.visibility !== 'hidden' && style.display !== 'none' && rect.width > 0 && rect.height > 0;"
        " if (!visible) throw new Error('element not visible');"
        " if (el.disabled || el.getAttribute('aria-disabled') === 'true') throw new Error('element disabled');"
        " const tag = (el.tagName || '').toLowerCase();"
        " const type = (el.getAttribute('type') || '').toLowerCase();"
        " const editable = el.isContentEditable || tag === 'textarea' || tag === 'select' || el.getAttribute('role') === 'combobox' || el.getAttribute('contenteditable') === 'true' || (tag === 'input' && type !== 'hidden');"
        " if (!editable) throw new Error('element not editable');"
        " if (typeof el.focus === 'function') el.focus();"
        " const proto = el instanceof HTMLTextAreaElement"
        "   ? HTMLTextAreaElement.prototype"
        "   : el instanceof HTMLInputElement ? HTMLInputElement.prototype : null;"
        " const setter = proto && Object.getOwnPropertyDescriptor(proto, 'value')?.set;"
        " if (setter) setter.call(el, text);"
        " else if (el.isContentEditable) el.textContent = text;"
        " else el.value = text;"
        " el.dispatchEvent(new InputEvent('input', { bubbles: true, inputType: 'insertText', data: text }));"
        " el.dispatchEvent(new Event('change', { bubbles: true }));"
        "})()"
    )


def _dom_type_element_function() -> str:
    return (
        "(el, text) => {"
        " if (!el) throw new Error('element not found');"
        " const style = window.getComputedStyle(el);"
        " const rect = el.getBoundingClientRect();"
        " const visible = style.visibility !== 'hidden' && style.display !== 'none' && rect.width > 0 && rect.height > 0;"
        " if (!visible) throw new Error('element not visible');"
        " if (el.disabled || el.getAttribute('aria-disabled') === 'true') throw new Error('element disabled');"
        " if (typeof el.scrollIntoView === 'function') el.scrollIntoView({block:'center', inline:'center'});"
        " if (typeof el.focus === 'function') el.focus({preventScroll: true});"
        " const tag = (el.tagName || '').toLowerCase();"
        " const type = (el.getAttribute('type') || '').toLowerCase();"
        " const editable = el.isContentEditable || tag === 'textarea' || tag === 'select' || el.getAttribute('role') === 'combobox' || el.getAttribute('contenteditable') === 'true' || (tag === 'input' && type !== 'hidden');"
        " if (!editable) {"
        "   const opts = {bubbles: true, cancelable: true, view: window};"
        "   for (const type of ['pointerdown','mousedown','pointerup','mouseup']) el.dispatchEvent(new MouseEvent(type, opts));"
        "   if (typeof el.click === 'function') el.click();"
        "   else el.dispatchEvent(new MouseEvent('click', opts));"
        "   return {ok: true, clicked: true, editable: false};"
        " }"
        " const before = 'value' in el ? String(el.value || '') : String(el.textContent || '');"
        " const proto = el instanceof HTMLTextAreaElement ? HTMLTextAreaElement.prototype : el instanceof HTMLInputElement ? HTMLInputElement.prototype : null;"
        " const setter = proto && Object.getOwnPropertyDescriptor(proto, 'value')?.set;"
        " if (setter) setter.call(el, text);"
        " else if ('value' in el) el.value = text;"
        " else el.textContent = text;"
        " el.dispatchEvent(new InputEvent('input', {bubbles: true, inputType: 'insertText', data: text}));"
        " el.dispatchEvent(new Event('change', {bubbles: true}));"
        " const after = 'value' in el ? String(el.value || '') : String(el.textContent || '');"
        " return {ok: true, clicked: false, editable: true, before, after};"
        "}"
    )


def _dom_click_script(selector: str) -> str:
    return (
        "(() => {"
        f" const el = document.querySelector({json.dumps(selector)});"
        " if (!el) throw new Error(`selector not found: ${selector}`);"
        " if (typeof el.scrollIntoView === 'function') el.scrollIntoView({block:'center', inline:'center'});"
        " if (typeof el.focus === 'function') el.focus();"
        " const opts = { bubbles: true, cancelable: true, view: window };"
        " for (const type of ['pointerdown','mousedown','pointerup','mouseup']) el.dispatchEvent(new MouseEvent(type, opts));"
        " if (typeof el.click === 'function') el.click();"
        " else el.dispatchEvent(new MouseEvent('click', opts));"
        "})()"
    )


def _dom_click_target_script(target: dict[str, object]) -> str:
    selector = str(target.get("selector") or "").strip()
    if selector:
        return _dom_click_script(selector)
    expected = [
        str(target.get(key) or "").strip()
        for key in ("text", "label", "placeholder", "name")
        if str(target.get(key) or "").strip()
    ]
    role = str(target.get("role") or "").strip()
    return (
        "(() => {"
        f" const expected = {json.dumps(expected)};"
        f" const role = {json.dumps(role)};"
        " const normalize = (value) => String(value || '').toLowerCase().replace(/[^a-z0-9]+/g, ' ').trim();"
        " const wanted = expected.map(normalize).filter(Boolean);"
        " const visible = (el) => {"
        "   const style = window.getComputedStyle(el);"
        "   const rect = el.getBoundingClientRect();"
        "   return style.visibility !== 'hidden' && style.display !== 'none' && rect.width > 0 && rect.height > 0;"
        " };"
        " const textOf = (el) => ["
        "   el.getAttribute('aria-label'), el.getAttribute('placeholder'), el.getAttribute('name'),"
        "   el.getAttribute('title'), 'value' in el ? el.value : '', el.innerText, el.textContent"
        " ].filter(Boolean).join(' ');"
        " const compatible = (value) => {"
        "   const normalized = normalize(value);"
        "   return normalized && wanted.some((item) => normalized === item || normalized.includes(item) || item.includes(normalized));"
        " };"
        " const roleMatches = (el) => !role || normalize(el.getAttribute('role')) === normalize(role) || normalize(el.tagName) === normalize(role);"
        " const candidates = Array.from(document.querySelectorAll('button,a,input,textarea,select,label,[role],[tabindex],li,div,span')).filter(visible);"
        " const match = candidates.find((el) => roleMatches(el) && compatible(textOf(el)));"
        " if (!match) throw new Error('target not found');"
        " const clickable = match.closest('button,a,[role=\"button\"],[role=\"menuitem\"],input,label,[tabindex]') || match;"
        " if (typeof clickable.scrollIntoView === 'function') clickable.scrollIntoView({block:'center', inline:'center'});"
        " if (typeof clickable.focus === 'function') clickable.focus();"
        " const opts = { bubbles: true, cancelable: true, view: window };"
        " for (const type of ['pointerdown','mousedown','pointerup','mouseup']) clickable.dispatchEvent(new MouseEvent(type, opts));"
        " if (typeof clickable.click === 'function') clickable.click();"
        " else clickable.dispatchEvent(new MouseEvent('click', opts));"
        " return true;"
        "})()"
    )


def _active_combobox_option_click_script(text: str) -> str:
    return (
        "(() => {"
        f" const needle = {json.dumps(text)}.trim().toLowerCase();"
        " if (!needle) return false;"
        " const normalize = (value) => (value || '').toLowerCase().replace(/\\b(west)\\b/g, 'w').replace(/\\b(east)\\b/g, 'e').replace(/\\b(north)\\b/g, 'n').replace(/\\b(south)\\b/g, 's').replace(/[^a-z0-9]+/g, ' ').trim();"
        " const needleNorm = normalize(needle);"
        " const needleTokens = needleNorm.split(' ').filter(Boolean);"
        " const needleNums = needleTokens.filter((token) => /\\d/.test(token));"
        " const needleWords = needleTokens.filter((token) => !/\\d/.test(token) && token.length >= 3);"
        " const compatible = (text) => {"
        "   const textNorm = normalize(text);"
        "   if (!textNorm) return false;"
        "   const textTokens = textNorm.split(' ').filter(Boolean);"
        "   if (needleNums.length > 0) return needleNums.every((token) => textTokens.includes(token)) && (!needleWords.length || needleWords.some((token) => textTokens.includes(token)));"
        "   if (needleWords.length > 1) return needleWords.every((token) => textTokens.includes(token));"
        "   if (needleWords.length === 1) return textTokens.includes(needleWords[0]);"
        "   return textNorm.includes(needleNorm);"
        " };"
        " const active = document.activeElement;"
        " const controlled = active && (active.getAttribute('aria-controls') || active.getAttribute('aria-owns'));"
        " if (!controlled) return false;"
        " const root = document.getElementById(controlled);"
        " if (!root) return false;"
        " const visible = (el) => !!(el.offsetWidth || el.offsetHeight || el.getClientRects().length);"
        " const directText = (el) => Array.from(el.childNodes || []).filter((node) => node.nodeType === Node.TEXT_NODE).map((node) => node.textContent || '').join(' ').trim();"
        " const optionLike = Array.from(root.querySelectorAll('[role=\"option\"],button,[role=\"button\"],li,[data-testid*=\"option\" i],[data-baseweb*=\"menu\" i] div')).filter(visible);"
        " const leafLike = Array.from(root.querySelectorAll('*')).filter((el) => visible(el) && !Array.from(el.children || []).some(visible));"
        " const candidates = [...optionLike, ...leafLike];"
        " const seen = new Set();"
        " const match = candidates.find((el) => {"
        "   if (seen.has(el)) return false;"
        "   seen.add(el);"
        "   const text = (directText(el) || el.getAttribute('aria-label') || el.innerText || el.textContent || '').trim();"
        "   return text && compatible(text);"
        " });"
        " if (!match) return false;"
        " const clickable = match.closest('button,[role=\"option\"],[role=\"button\"],li,div') || match;"
        " if (typeof clickable.scrollIntoView === 'function') clickable.scrollIntoView({block:'center', inline:'center'});"
        " if (typeof clickable.focus === 'function') clickable.focus();"
        " const opts = { bubbles: true, cancelable: true, view: window };"
        " for (const type of ['pointerdown','mousedown','pointerup','mouseup']) clickable.dispatchEvent(new MouseEvent(type, opts));"
        " if (typeof clickable.click === 'function') clickable.click();"
        " else clickable.dispatchEvent(new MouseEvent('click', opts));"
        " return true;"
        "})()"
    )


def _semantic_selector_for_target(target: dict[str, object]) -> str:
    value = str(
        target.get("selector")
        or target.get("label")
        or target.get("placeholder")
        or target.get("text")
        or target.get("name")
        or ""
    ).strip()
    if not value:
        raise ValueError("Provide selector, label, placeholder, text, or role/name.")
    return value


def _first_locator(locator: Any) -> Any:
    first = getattr(locator, "first", None)
    if callable(first):
        return first()
    return first or locator


async def _maybe_await(value: Any) -> Any:
    if asyncio.iscoroutine(value):
        return await value
    return value


def _base_locator_for_target(page: object, target: dict[str, object]):
    selector = str(target.get("selector") or "").strip()
    if selector and hasattr(page, "locator"):
        return page.locator(selector)
    label = str(target.get("label") or "").strip()
    if label and hasattr(page, "get_by_label"):
        return page.get_by_label(label)
    placeholder = str(target.get("placeholder") or "").strip()
    if placeholder and hasattr(page, "get_by_placeholder"):
        return page.get_by_placeholder(placeholder)
    role = str(target.get("role") or "").strip()
    name = str(target.get("name") or target.get("text") or "").strip()
    if role and hasattr(page, "get_by_role"):
        kwargs = {"name": name} if name else {}
        return page.get_by_role(role, **kwargs)
    text = str(target.get("text") or "").strip()
    if text and hasattr(page, "get_by_text"):
        return page.get_by_text(text)
    if name and hasattr(page, "get_by_text"):
        return page.get_by_text(name)
    if hasattr(page, "locator"):
        return page.locator(_semantic_selector_for_target(target))
    return None


def _target_locator_variants(target: dict[str, object]) -> list[dict[str, object]]:
    variants = [target]
    selector = str(target.get("selector") or "").strip()
    if not selector:
        return variants
    semantic_keys = ("label", "placeholder", "text", "name")
    existing_semantic = {key: target.get(key) for key in semantic_keys if target.get(key)}
    if existing_semantic:
        semantic = {key: value for key, value in target.items() if key != "selector"}
        variants.append(semantic)
        return variants
    for key in semantic_keys:
        variants.append({key: selector})
    return variants


def _dom_type_field_by_target_function() -> str:
    return (
        "(payload) => {"
        " const target = payload && payload.target ? payload.target : {};"
        " const text = String(payload && payload.text != null ? payload.text : '');"
        " const normalize = (value) => String(value || '').toLowerCase().replace(/&/g, ' and ').replace(/[^a-z0-9]+/g, ' ').trim();"
        " const generic = new Set(['input','textarea','select','role combobox']);"
        " const rawTargets = Object.entries(target).flatMap(([key, value]) => {"
        "   const raw = String(value || '').trim();"
        "   if (!raw) return [];"
        "   if (key === 'selector' && /^\\s*(input|textarea|select|\\[role=['\\\"]?combobox['\\\"]?\\])\\s*$/i.test(raw)) return [];"
        "   return [raw];"
        " });"
        " const targets = rawTargets.map(normalize).filter((value) => value && !generic.has(value));"
        " if (!targets.length) return {ok:false, reason:'no_semantic_target'};"
        " const visible = (el) => !!(el.offsetWidth || el.offsetHeight || el.getClientRects().length);"
        " const directText = (el) => Array.from(el.childNodes || []).filter((node) => node.nodeType === Node.TEXT_NODE).map((node) => node.textContent || '').join(' ').trim();"
        " const labelText = (el) => {"
        "   const parts = [];"
        "   const id = el.getAttribute('id');"
        "   if (id) document.querySelectorAll(`label[for=\"${CSS.escape(id)}\"]`).forEach((label) => parts.push(label.innerText || label.textContent || ''));"
        "   const wrapping = el.closest('label');"
        "   if (wrapping) parts.push(wrapping.innerText || wrapping.textContent || '');"
        "   const labelledBy = String(el.getAttribute('aria-labelledby') || '').split(/\\s+/).filter(Boolean);"
        "   labelledBy.forEach((ref) => { const node = document.getElementById(ref); if (node) parts.push(node.innerText || node.textContent || ''); });"
        "   const parent = el.parentElement;"
        "   if (parent) parts.push(directText(parent));"
        "   const previous = el.previousElementSibling;"
        "   if (previous) parts.push(previous.innerText || previous.textContent || '');"
        "   return parts.join(' ');"
        " };"
        " const candidates = Array.from(document.querySelectorAll('input, textarea, select, [contenteditable=\"true\"], [role=\"combobox\"]')).filter((el) => visible(el) && !el.disabled && el.getAttribute('aria-disabled') !== 'true');"
        " const score = (haystack, needle) => {"
        "   if (!haystack || !needle) return 0;"
        "   if (haystack.includes(needle) || needle.includes(haystack)) return 100 + needle.length;"
        "   const tokens = needle.split(' ').filter((token) => token.length > 1);"
        "   if (!tokens.length) return 0;"
        "   const matched = tokens.filter((token) => haystack.includes(token)).length;"
        "   if (matched === tokens.length) return 50 + matched;"
        "   return matched >= Math.min(2, tokens.length) ? matched : 0;"
        " };"
        " let best = null;"
        " for (const el of candidates) {"
        "   const haystack = normalize(["
        "     el.getAttribute('placeholder'), el.getAttribute('aria-label'), el.getAttribute('name'),"
        "     el.getAttribute('id'), el.getAttribute('title'), el.getAttribute('autocomplete'), labelText(el)"
        "   ].join(' '));"
        "   const candidateScore = Math.max(...targets.map((needle) => score(haystack, needle)));"
        "   if (candidateScore > 0 && (!best || candidateScore > best.score)) best = {el, score: candidateScore, haystack};"
        " }"
        " if (!best) return {ok:false, reason:'target_not_found'};"
        " const el = best.el;"
        " if (typeof el.scrollIntoView === 'function') el.scrollIntoView({block:'center', inline:'center'});"
        " if (typeof el.focus === 'function') el.focus({preventScroll:true});"
        " const before = 'value' in el ? String(el.value || '') : String(el.textContent || '');"
        " const proto = el instanceof HTMLTextAreaElement ? HTMLTextAreaElement.prototype : el instanceof HTMLInputElement ? HTMLInputElement.prototype : null;"
        " const setter = proto && Object.getOwnPropertyDescriptor(proto, 'value')?.set;"
        " if (setter) setter.call(el, text);"
        " else if ('value' in el) el.value = text;"
        " else el.textContent = text;"
        " el.dispatchEvent(new InputEvent('input', {bubbles:true, inputType:'insertText', data:text}));"
        " el.dispatchEvent(new Event('change', {bubbles:true}));"
        " const after = 'value' in el ? String(el.value || '') : String(el.textContent || '');"
        " return {ok:true, before, after, matched: best.haystack, score: best.score};"
        "}"
    )


def _selector_visible_editable_function() -> str:
    return (
        "(selector) => {"
        " const el = document.querySelector(String(selector || ''));"
        " if (!el) return null;"
        " const style = window.getComputedStyle(el);"
        " const rect = el.getBoundingClientRect();"
        " const visible = style.visibility !== 'hidden' && style.display !== 'none' && rect.width > 0 && rect.height > 0;"
        " const tag = (el.tagName || '').toLowerCase();"
        " const type = (el.getAttribute('type') || '').toLowerCase();"
        " const editable = el.isContentEditable || tag === 'textarea' || tag === 'select' || el.getAttribute('role') === 'combobox' || el.getAttribute('contenteditable') === 'true' || (tag === 'input' && type !== 'hidden');"
        " const enabled = !el.disabled && el.getAttribute('aria-disabled') !== 'true';"
        " return visible && enabled && editable;"
        "}"
    )


def _is_generic_field_target(target: dict[str, object]) -> bool:
    semantic_keys = ("label", "placeholder", "role", "name", "text")
    if any(str(target.get(key) or "").strip() for key in semantic_keys):
        return False
    selector = str(target.get("selector") or "").strip().lower()
    return selector in {"input", "textarea", "select", "[role=combobox]", "[role='combobox']", '[role="combobox"]'}


def _locator_for_target(page: object, target: dict[str, object]):
    locator = _base_locator_for_target(page, target)
    return _first_locator(locator) if locator is not None else None


async def _is_visible_locator(locator: Any) -> bool:
    is_visible = getattr(locator, "is_visible", None)
    if not callable(is_visible):
        return True
    try:
        return bool(await _maybe_await(is_visible(timeout=300)))
    except TypeError:
        try:
            return bool(await _maybe_await(is_visible()))
        except Exception:
            return False
    except Exception:
        return False


async def _is_enabled_locator(locator: Any) -> bool:
    is_enabled = getattr(locator, "is_enabled", None)
    if not callable(is_enabled):
        try:
            disabled = await _maybe_await(locator.get_attribute("disabled", timeout=300))
            return disabled is None
        except Exception:
            return True
    try:
        return bool(await _maybe_await(is_enabled(timeout=300)))
    except TypeError:
        try:
            return bool(await _maybe_await(is_enabled()))
        except Exception:
            return False
    except Exception:
        return False


async def _candidate_locators_for_target(page: object, target: dict[str, object]) -> list[Any]:
    locators: list[Any] = []
    for variant in _target_locator_variants(target):
        base = _base_locator_for_target(page, variant)
        if base is None:
            continue
        count_fn = getattr(base, "count", None)
        nth_fn = getattr(base, "nth", None)
        if not callable(count_fn) or not callable(nth_fn):
            locators.append(_first_locator(base))
            continue
        try:
            count = int(await _maybe_await(count_fn()))
        except Exception:
            locators.append(_first_locator(base))
            continue
        if count == 0:
            if str(variant.get("selector") or "").strip():
                locators.append(_first_locator(base))
            continue
        if count == 1:
            locators.append(_first_locator(base))
            continue
        candidates = [nth_fn(index) for index in range(min(count, 8))]
        visible: list[Any] = []
        hidden: list[Any] = []
        for candidate in candidates:
            if not await _is_enabled_locator(candidate):
                continue
            if await _is_visible_locator(candidate):
                visible.append(candidate)
            else:
                hidden.append(candidate)
        locators.extend(visible + hidden)
    return locators


async def _click_with_dom_fallback(page: object, selector: str) -> None:
    original_error: BaseException | None = None
    click = getattr(page, "click", None)
    if callable(click):
        try:
            result = click(selector, timeout=_CLICK_TIMEOUT_MS)
            if asyncio.iscoroutine(result):
                await result
            return
        except TypeError:
            try:
                result = click(selector)
                if asyncio.iscoroutine(result):
                    await result
                return
            except Exception as exc:
                original_error = exc
        except Exception as exc:
            original_error = exc
    else:
        original_error = RuntimeError("page does not support click")
    locator = getattr(page, "locator", None)
    if callable(locator):
        try:
            target = locator(selector)
            result = target.click(force=True, timeout=_CLICK_TIMEOUT_MS)
            if asyncio.iscoroutine(result):
                await result
            return
        except Exception as exc:
            original_error = original_error or exc
        try:
            target = locator(selector)
            dispatch = getattr(target, "dispatch_event", None)
            if callable(dispatch):
                result = dispatch("click", timeout=_CLICK_TIMEOUT_MS)
                if asyncio.iscoroutine(result):
                    await result
                return
        except Exception as exc:
            original_error = original_error or exc
    evaluate = getattr(page, "evaluate", None)
    if not callable(evaluate):
        raise original_error
    try:
        result = evaluate(_dom_click_script(selector))
        if asyncio.iscoroutine(result):
            await result
    except Exception:
        if original_error is not None:
            raise original_error
        raise


async def _click_target_with_fallback(page: object, target: dict[str, object]) -> None:
    selector = _semantic_selector_for_target(target)
    if await _click_active_combobox_option(page, target):
        return
    original_error: BaseException | None = None
    candidates = await _candidate_locators_for_target(page, target)
    if not candidates and not str(target.get("selector") or "").strip():
        raise RuntimeError("No matching element found.")
    for locator in candidates:
        click = getattr(locator, "click", None)
        if callable(click):
            try:
                result = click(timeout=_CLICK_TIMEOUT_MS)
                if asyncio.iscoroutine(result):
                    await result
                return
            except Exception as exc:
                original_error = exc
            try:
                result = click(force=True, timeout=_CLICK_TIMEOUT_MS)
                if asyncio.iscoroutine(result):
                    await result
                return
            except Exception as exc:
                original_error = original_error or exc
        dispatch = getattr(locator, "dispatch_event", None)
        if callable(dispatch):
            try:
                result = dispatch("click", timeout=_CLICK_TIMEOUT_MS)
                if asyncio.iscoroutine(result):
                    await result
                return
            except Exception as exc:
                original_error = original_error or exc
    try:
        evaluate = getattr(page, "evaluate", None)
        if callable(evaluate) and not str(target.get("selector") or "").strip():
            result = evaluate(_dom_click_target_script(target))
            if asyncio.iscoroutine(result):
                await result
            return
        await _click_with_dom_fallback(page, selector)
    except Exception:
        if original_error is not None:
            raise original_error
        raise


async def _click_active_combobox_option(page: object, target: dict[str, object]) -> bool:
    text = str(target.get("text") or target.get("name") or "").strip()
    if not text:
        return False
    evaluate = getattr(page, "evaluate", None)
    if not callable(evaluate):
        return False
    try:
        result = evaluate(_active_combobox_option_click_script(text))
        if asyncio.iscoroutine(result):
            result = await result
        return bool(result)
    except Exception:
        return False


async def _active_combobox_has_options(page: object) -> bool:
    evaluate = getattr(page, "evaluate", None)
    if not callable(evaluate):
        return False
    try:
        result = evaluate(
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
        )
        if asyncio.iscoroutine(result):
            result = await result
        return bool(result)
    except Exception:
        return False


async def _type_text_with_dom_fallback(page: object, selector: str, text: str) -> None:
    visible_editable = await _selector_targets_visible_editable(page, selector)
    if visible_editable is False:
        raise RuntimeError("Selector does not point to a visible editable field.")
    original_error: BaseException | None = None
    fill = getattr(page, "fill", None)
    if callable(fill):
        try:
            result = fill(selector, text, timeout=_TYPE_TEXT_TIMEOUT_MS)
            if asyncio.iscoroutine(result):
                await result
            return
        except TypeError:
            try:
                result = fill(selector, text)
                if asyncio.iscoroutine(result):
                    await result
                return
            except Exception as exc:
                original_error = exc
        except Exception as exc:
            original_error = exc
    else:
        original_error = RuntimeError("page does not support fill")
    locator = getattr(page, "locator", None)
    if callable(locator):
        try:
            target = locator(selector)
            result = target.fill(text, force=True, timeout=_TYPE_TEXT_TIMEOUT_MS)
            if asyncio.iscoroutine(result):
                await result
            return
        except Exception as exc:
            original_error = original_error or exc
    evaluate = getattr(page, "evaluate", None)
    if not callable(evaluate):
        raise original_error
    try:
        result = evaluate(_dom_type_script(selector, text))
        if asyncio.iscoroutine(result):
            await result
    except Exception:
        if original_error is not None:
            raise original_error
        raise


async def _type_field_with_dom_target(page: object, target: dict[str, object], text: str) -> bool:
    evaluate = getattr(page, "evaluate", None)
    if not callable(evaluate):
        return False
    try:
        result = evaluate(_dom_type_field_by_target_function(), {"target": target, "text": text})
        if asyncio.iscoroutine(result):
            result = await result
    except Exception:
        return False
    if not isinstance(result, dict) or not result.get("ok"):
        return False
    after = str(result.get("after") or "").strip()
    return bool(after) and (text.strip() in after or after in text.strip())


async def _is_editable_locator(locator: Any) -> bool:
    evaluate = getattr(locator, "evaluate", None)
    if not callable(evaluate):
        return True
    script = """(el) => {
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
    try:
        result = evaluate(script, timeout=500)
        if asyncio.iscoroutine(result):
            result = await result
    except TypeError:
        try:
            result = evaluate(script)
            if asyncio.iscoroutine(result):
                result = await result
        except Exception:
            return True
    except Exception:
        return True
    return bool(result)


async def _selector_targets_visible_editable(page: object, selector: str) -> bool | None:
    evaluate = getattr(page, "evaluate", None)
    if not callable(evaluate):
        return None
    try:
        result = evaluate(_selector_visible_editable_function(), selector)
        if asyncio.iscoroutine(result):
            result = await result
    except Exception:
        return None
    if result is None:
        return None
    return bool(result)


async def _type_target_with_fallback(page: object, target: dict[str, object], text: str) -> None:
    selector = _semantic_selector_for_target(target)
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
            result = locator.fill(text, timeout=_TYPE_TEXT_TIMEOUT_MS)
            if asyncio.iscoroutine(result):
                await result
            had_options = await _active_combobox_has_options(page)
            committed = await _click_active_combobox_option(page, {"text": text})
            if had_options and not committed:
                raise RuntimeError("No compatible active combobox suggestion matched the typed text.")
            matches = await _locator_value_matches(locator, text)
            if matches is True:
                return
            if matches is None and allow_unverified_success:
                unverified_success = True
            continue
        except Exception as exc:
            original_error = exc
        try:
            result = locator.fill(text, force=True, timeout=_TYPE_TEXT_TIMEOUT_MS)
            if asyncio.iscoroutine(result):
                await result
            had_options = await _active_combobox_has_options(page)
            committed = await _click_active_combobox_option(page, {"text": text})
            if had_options and not committed:
                raise RuntimeError("No compatible active combobox suggestion matched the typed text.")
            matches = await _locator_value_matches(locator, text)
            if matches is True:
                return
            if matches is None and allow_unverified_success:
                unverified_success = True
            continue
        except Exception as exc:
            original_error = original_error or exc
        press = getattr(locator, "press_sequentially", None)
        if callable(press):
            try:
                result = press(text, timeout=_TYPE_TEXT_TIMEOUT_MS)
                if asyncio.iscoroutine(result):
                    await result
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
        evaluate = getattr(locator, "evaluate", None)
        if callable(evaluate):
            try:
                result = evaluate(_dom_type_element_function(), text, timeout=_TYPE_TEXT_TIMEOUT_MS)
                if asyncio.iscoroutine(result):
                    await result
                return
            except TypeError:
                try:
                    result = evaluate(_dom_type_element_function(), text)
                    if asyncio.iscoroutine(result):
                        await result
                    return
                except Exception as exc:
                    original_error = original_error or exc
            except Exception as exc:
                original_error = original_error or exc
    if await _type_field_with_dom_target(page, target, text):
        return
    if unverified_success:
        return
    if _is_generic_field_target(target):
        if original_error is not None:
            raise original_error
        raise RuntimeError("Typed text did not appear in any matching field.")
    try:
        await _type_text_with_dom_fallback(page, selector, text)
    except Exception:
        if original_error is not None:
            raise original_error
        raise


async def _locator_value_matches(locator: Any, text: str) -> bool | None:
    expected = text.strip()
    if not expected:
        return True
    value: str | None = None
    input_value = getattr(locator, "input_value", None)
    if callable(input_value):
        try:
            raw_value = await _maybe_await(input_value(timeout=500))
            value = str(raw_value) if raw_value is not None else None
        except TypeError:
            try:
                raw_value = await _maybe_await(input_value())
                value = str(raw_value) if raw_value is not None else None
            except Exception:
                value = None
        except Exception:
            value = None
    if value is None:
        get_attribute = getattr(locator, "get_attribute", None)
        if callable(get_attribute):
            for attr in ("value", "title"):
                try:
                    attr_value = await _maybe_await(get_attribute(attr, timeout=500))
                except TypeError:
                    try:
                        attr_value = await _maybe_await(get_attribute(attr))
                    except Exception:
                        attr_value = None
                except Exception:
                    attr_value = None
                if attr_value:
                    value = str(attr_value)
                    break
    if value is None:
        return None
    actual = value.strip()
    if not actual:
        return False
    if expected in actual or actual in expected:
        return True
    def normalize(raw: str) -> str:
        lowered = raw.lower()
        for word, abbreviation in (("west", "w"), ("east", "e"), ("north", "n"), ("south", "s")):
            lowered = re.sub(rf"\b{word}\b", abbreviation, lowered)
        return lowered
    expected_tokens = [token for token in re.split(r"[^a-z0-9]+", normalize(expected)) if token]
    actual_tokens = [token for token in re.split(r"[^a-z0-9]+", normalize(actual)) if token]
    expected_numbers = [token for token in expected_tokens if any(char.isdigit() for char in token)]
    if expected_numbers:
        actual_set = set(actual_tokens)
        return all(token in actual_set for token in expected_numbers) and any(
            token in actual_set for token in expected_tokens if not any(char.isdigit() for char in token)
        )
    return False


class _RawCDPClient:
    def __init__(self, websocket_url: str) -> None:
        self.websocket_url = websocket_url
        self._ws = None
        self._next_id = 0
        self._pending: dict[int, asyncio.Future] = {}
        self._event_waiters: dict[str, list[asyncio.Future]] = {}
        self._event_backlog: dict[str, list[dict[str, object]]] = {}
        self.network_observer = None
        self._reader_task: asyncio.Task | None = None
        self._send_lock = asyncio.Lock()

    async def connect(self) -> None:
        if self._ws is not None:
            return
        import websockets

        self._ws = await websockets.connect(self.websocket_url, max_size=None)
        self._reader_task = asyncio.create_task(self._reader())

    async def _reader(self) -> None:
        try:
            async for raw_message in self._ws:
                try:
                    message = json.loads(raw_message)
                except json.JSONDecodeError:
                    continue
                message_id = message.get("id") if isinstance(message, dict) else None
                if isinstance(message_id, int):
                    future = self._pending.pop(message_id, None)
                    if future is not None and not future.done():
                        if "error" in message:
                            future.set_exception(RuntimeError(str(message.get("error"))))
                        else:
                            future.set_result(message.get("result") or {})
                    continue
                method = message.get("method") if isinstance(message, dict) else None
                if isinstance(method, str):
                    params = message.get("params") if isinstance(message.get("params"), dict) else {}
                    if method.startswith("Network."):
                        if self.network_observer is not None:
                            try:
                                self.network_observer(method, params)
                            except (AttributeError, TypeError, ValueError):
                                pass  # A malformed optional event cannot stop the transport reader.
                        continue  # Network payloads must never enter the event backlog.
                    waiters = self._event_waiters.pop(method, [])
                    delivered = False
                    for future in waiters:
                        if not future.done():
                            future.set_result(params)
                            delivered = True
                    if not delivered:
                        backlog = self._event_backlog.setdefault(method, [])
                        backlog.append(params)
                        del backlog[:-5]
        except Exception as exc:
            for future in list(self._pending.values()):
                if not future.done():
                    future.set_exception(exc)
            for waiters in list(self._event_waiters.values()):
                for future in waiters:
                    if not future.done():
                        future.set_exception(exc)

    async def send(self, method: str, params: dict[str, object] | None = None, *, timeout: float = 10) -> dict[str, object]:
        await self.connect()
        async with self._send_lock:
            self._next_id += 1
            message_id = self._next_id
            future = asyncio.get_running_loop().create_future()
            self._pending[message_id] = future
            await self._ws.send(json.dumps({"id": message_id, "method": method, "params": params or {}}))
        return await asyncio.wait_for(future, timeout=timeout)

    async def wait_event(self, method: str, *, timeout: float, predicate=None) -> dict[str, object]:
        deadline = asyncio.get_running_loop().time() + timeout
        while True:
            backlog = self._event_backlog.get(method)
            if backlog:
                params = backlog.pop(0)
            else:
                future = asyncio.get_running_loop().create_future()
                waiters = self._event_waiters.setdefault(method, [])
                waiters.append(future)
                try:
                    params = await asyncio.wait_for(future,
                        timeout=max(0, deadline - asyncio.get_running_loop().time()))
                finally:
                    if future in waiters:
                        waiters.remove(future)
            if predicate is None or predicate(params):
                return params
            if asyncio.get_running_loop().time() >= deadline:
                raise TimeoutError("No matching browser lifecycle event arrived")

    async def close(self) -> None:
        if self._reader_task is not None:
            self._reader_task.cancel()
            try:
                await self._reader_task
            except BaseException:
                pass
            self._reader_task = None
        if self._ws is not None:
            try:
                await self._ws.close()
            finally:
                self._ws = None


class _RawCDPPage:
    def __init__(
        self,
        target: dict[str, object],
        *,
        cdp_url: str = "",
        close_target_on_close: bool = False,
    ) -> None:
        self.target_id = str(target.get("id") or "")
        self.url = str(target.get("url") or "")
        self._client = _RawCDPClient(str(target.get("webSocketDebuggerUrl") or ""))
        self._cdp_url = str(cdp_url or "").strip()
        self._close_target_on_close = close_target_on_close
        self._closed = False
        self._action_network_enabled = False
        self._action_network_lock = asyncio.Lock()

    async def post_saved_form(self, source_url, submission, option_value):
        """Submit from an isolated world in this run's Chrome tab."""
        tree = await self._client.send("Page.getFrameTree", timeout=1)
        frame = tree["frameTree"]["frame"]
        world = await self._client.send("Page.createIsolatedWorld", {
            "frameId": frame["id"], "worldName": "nullion-saved-form",
        }, timeout=1)
        await self._client.send("Network.setBypassServiceWorker", {"bypass": True}, timeout=1)
        params = json.dumps({
            "source": source_url, "url": submission.url,
            "body": urlencode({**submission.fields, submission.option_field: option_value}),
            "field": submission.success_field, "expected": submission.success_value,
        })
        expression = """(async plan => {
            if (location.href !== plan.source) return {reason:'source_url_changed', not_dispatched:true};
            const response = await fetch(plan.url, {
              method:'POST', credentials:'same-origin', mode:'same-origin', redirect:'manual',
              headers:{'Content-Type':'application/x-www-form-urlencoded', 'X-Requested-With':'XMLHttpRequest'},
              body:plan.body, signal:AbortSignal.timeout(10000),
            });
            if (response.type === 'opaqueredirect') return {reason:'submission_redirect_blocked'};
            const http_status = response.status;
            if (!response.ok) return {http_status, reason:'submission_http_error'};
            let body;
            try { body = await response.json(); }
            catch { return {http_status, reason:'submission_response_unrecognized'}; }
            if (body === null || typeof body !== 'object' || !Object.hasOwn(body, plan.field) ||
                body[plan.field] !== plan.expected) return {http_status, reason:'submission_not_acknowledged'};
            return {http_status, confirmed:true};
        })(""" + params + ")"
        result = await self._client.send("Runtime.evaluate", {
            "expression": expression, "contextId": world["executionContextId"],
            "awaitPromise": True, "returnByValue": True,
        }, timeout=11)
        evidence = result.get("result", {}).get("value")
        return evidence if isinstance(evidence, dict) else {"reason": "submission_transport_failed"}

    async def start_action_observation(self):
        from nullion.plugins.browser_plugin.browser_observation import ActionNetworkObservation

        try:
            tree = await self._client.send("Page.getFrameTree", timeout=1)
            frame = tree["frameTree"]["frame"]
        except Exception:
            return ActionNetworkObservation(self, self.url)
        frame_id = frame["id"]
        observation = ActionNetworkObservation(self, frame["url"])
        def receive(method, params):
            request_id = params.get("requestId")
            if method == "Network.requestWillBeSent" and params.get("frameId") == frame_id:
                redirect = params.get("redirectResponse")
                if isinstance(redirect, dict):
                    observation.response(request_id, redirect.get("status"))
                    observation.finished(request_id)
                request = params.get("request") or {}
                observation.request(request_id, request.get("url", ""), params.get("type", ""))
            elif method == "Network.responseReceived":
                observation.response(request_id, (params.get("response") or {}).get("status"))
            elif method in {"Network.loadingFinished", "Network.loadingFailed"}:
                observation.finished(request_id, failed=method == "Network.loadingFailed")

        async def detach():
            async with self._action_network_lock:
                if self._client.network_observer is receive:
                    self._client.network_observer = None
                    try:
                        await self._client.send("Network.disable", timeout=0.5)
                    except Exception:
                        pass
                    finally:
                        self._action_network_enabled = False

        async with self._action_network_lock:
            if not self._action_network_enabled:
                try:
                    await self._client.send("Network.enable", {"maxPostDataSize": 0}, timeout=1)
                except Exception:
                    return observation
                self._action_network_enabled = True
            self._client.network_observer = receive
        observation.attach(detach)
        return observation

    def is_closed(self) -> bool:
        return self._closed

    async def _ensure_page_enabled(self) -> None:
        await self._client.send("Page.enable", timeout=5)
        try:
            await self._client.send("Runtime.enable", timeout=5)
        except Exception:
            pass

    async def goto(self, url: str, **_kwargs: object) -> object:
        await self._ensure_page_enabled()
        lifecycle_enabled = True
        try:
            await self._client.send("Page.setLifecycleEventsEnabled", {"enabled": True}, timeout=5)
        except RuntimeError:
            # Older CDP endpoints may lack lifecycle events. Their fresh DOM
            # event is still preferable to an earlier document's queued event.
            lifecycle_enabled = False
        for method in ("Page.domContentEventFired", "Page.loadEventFired",
                       "Page.lifecycleEvent", "Page.navigatedWithinDocument"):
            self._client._event_backlog.pop(method, None)
        navigation = await self._client.send("Page.navigate", {"url": url}, timeout=10)
        if navigation.get("errorText"):
            try:
                await self._client.wait_event("Page.domContentEventFired", timeout=1)
            except TimeoutError:
                pass
            raise RuntimeError("Browser navigation failed: " + str(navigation["errorText"]))
        if navigation.get("isDownload"):
            raise RuntimeError("Navigation started a download rather than loading a source document")
        loader_id, frame_id = navigation.get("loaderId"), navigation.get("frameId")
        if loader_id and lifecycle_enabled:
            await self._client.wait_event("Page.lifecycleEvent", timeout=30,
                predicate=lambda event: event.get("loaderId") == loader_id
                    and event.get("frameId") == frame_id
                    and event.get("name") in {"DOMContentLoaded", "load"})
        elif frame_id and not loader_id:
            # The protocol omits loaderId for same-document navigation. It does
            # not generate another document-load event or require a 30s wait.
            try:
                await self._client.wait_event("Page.navigatedWithinDocument", timeout=2,
                    predicate=lambda event: event.get("frameId") == frame_id)
            except TimeoutError:
                pass
        else:
            await self._client.wait_event("Page.domContentEventFired", timeout=30)
        document = await self.evaluate("() => ({url: location.href, readyState: document.readyState})")
        # A requested URL is a navigation argument, not observed provenance.
        # Redirects and unsupported readback must not inherit that argument.
        self.url = str(document.get("url") or "") if isinstance(document, dict) else ""
        if isinstance(document, dict) and document.get("readyState") not in {"interactive", "complete"}:
            raise RuntimeError("The navigated browser document is not ready")
        return SimpleNamespace(status=0)

    async def click(self, selector: str, **_kwargs: object) -> None:
        await self.evaluate(
            f"(() => {{ const el = document.querySelector({json.dumps(selector)}); if (!el) throw new Error('selector not found'); el.click(); }})()"
        )

    async def click_target(self, target: dict[str, object]) -> None:
        # A raw CDP page cannot interpret Playwright locators. Resolve
        # semantic targets as DOM data and keep explicit CSS separate.
        script = r"""(async target => {
          const normalized = value => String(value || '').normalize('NFKC')
            .replace(/\\s+/g, ' ').trim().toLocaleLowerCase();
          const equal = (actual, expected) => normalized(actual) === normalized(expected);
          const implicit = {BUTTON:'button', A:'link', INPUT:'textbox',
            TEXTAREA:'textbox', SELECT:'combobox', OPTION:'option'};
          const actionable = el => !el.matches(':disabled')
            && !el.closest('[aria-disabled="true"],[inert]')
            && !!el.getClientRects().length && getComputedStyle(el).visibility === 'visible'
            && (!el.checkVisibility || el.checkVisibility({opacityProperty:true, visibilityProperty:true}));
          const labels = el => [
            el.getAttribute('aria-label'),
            (el.getAttribute('aria-labelledby') || '').split(/\\s+/).filter(Boolean)
              .map(id => document.getElementById(id)?.textContent || '').join(' '),
            ...Array.from(el.labels || [], label => label.innerText),
          ].filter(Boolean);
          const matches = () => {
            if (target.selector) return [...document.querySelectorAll(target.selector)].filter(actionable);
            return [...document.querySelectorAll('button,a,input,textarea,select,option,label,li,[role],[tabindex]')]
              .filter(el => {
                if (!actionable(el)) return false;
                if (target.role && !equal(el.getAttribute('role') || implicit[el.tagName], target.role)) return false;
                if (target.label) return labels(el).some(label => equal(label, target.label));
                if (target.placeholder) return equal(el.getAttribute('placeholder'), target.placeholder);
                const name = target.name || target.text;
                return !name ? Boolean(target.role) : [...labels(el), el.innerText].some(text => equal(text, name));
              });
          };
          let found;
          try { found = matches(); }
          catch { return 'invalid_selector'; }
          if (found.length !== 1) found = await new Promise(resolve => {
            const done = () => { observer.disconnect(); clearTimeout(timer); resolve(found); };
            const observer = new MutationObserver(() => { found = matches(); if (found.length === 1) done(); });
            const timer = setTimeout(done, 5000);
            observer.observe(document, {subtree:true, childList:true, attributes:true, characterData:true});
          });
          if (found.length !== 1) return found.length ? 'ambiguous_target' : 'target_not_found';
          const el = found[0];
          el.scrollIntoView({block:'center', inline:'center'});
          el.click();
          return 'dispatched';
        })("""
        result = await self.evaluate(script + json.dumps(target) + ")")
        if isinstance(result, str) and result in {"ambiguous_target", "invalid_selector", "target_not_found"}:
            raise BrowserTargetError(result)
        if result != "dispatched":
            raise RuntimeError("Browser action returned no dispatch receipt.")

    async def fill(self, selector: str, text: str) -> None:
        await self.evaluate(
            "(() => {"
            f" const el = document.querySelector({json.dumps(selector)});"
            " if (!el) throw new Error('selector not found');"
            f" el.value = {json.dumps(text)};"
            " el.dispatchEvent(new Event('input', {bubbles: true}));"
            " el.dispatchEvent(new Event('change', {bubbles: true}));"
            "})()"
        )

    async def inner_text(self, selector: str) -> str:
        value = await self.evaluate(
            f"(() => {{ const el = document.querySelector({json.dumps(selector)}); return el ? el.innerText : ''; }})()"
        )
        return str(value or "")

    def locator(self, selector: str) -> object:
        page = self

        class _Locator:
            @property
            def first(self) -> "_Locator":
                return self

            async def click(self, **_kwargs: object) -> None:
                await page.click(selector)

            async def dispatch_event(self, event_name: str, **_kwargs: object) -> None:
                await page.evaluate(
                    "(() => {"
                    f" const el = document.querySelector({json.dumps(selector)});"
                    " if (!el) throw new Error('selector not found');"
                    f" el.dispatchEvent(new Event({json.dumps(event_name)}, {{bubbles: true, cancelable: true}}));"
                    "})()"
                )

            async def fill(self, text: str, **_kwargs: object) -> None:
                await page.fill(selector, text)

            async def inner_text(self, **_kwargs: object) -> str:
                return await page.inner_text(selector)

            async def input_value(self, **_kwargs: object) -> str:
                value = await page.evaluate(
                    f"(() => {{ const el = document.querySelector({json.dumps(selector)}); return el && 'value' in el ? el.value : ''; }})()"
                )
                return str(value or "")

            async def get_attribute(self, name: str, **_kwargs: object) -> str | None:
                value = await page.evaluate(
                    "(() => {"
                    f" const el = document.querySelector({json.dumps(selector)});"
                    f" return el ? el.getAttribute({json.dumps(name)}) : null;"
                    "})()"
                )
                return str(value) if value is not None else None

            async def is_visible(self, **_kwargs: object) -> bool:
                return bool(
                    await page.evaluate(
                        "(() => {"
                        f" const el = document.querySelector({json.dumps(selector)});"
                        " return !!(el && (el.offsetWidth || el.offsetHeight || el.getClientRects().length));"
                        "})()"
                    )
                )

            async def is_enabled(self, **_kwargs: object) -> bool:
                return bool(
                    await page.evaluate(
                        "(() => {"
                        f" const el = document.querySelector({json.dumps(selector)});"
                        " return !!(el && !el.disabled && el.getAttribute('aria-disabled') !== 'true');"
                        "})()"
                    )
                )

            async def evaluate(self, function: str, *args: object, **_kwargs: object) -> object:
                arg_expression = json.dumps(args[0] if args else None)
                return await page.evaluate(
                    "(() => {"
                    f" const el = document.querySelector({json.dumps(selector)});"
                    f" return ({function})(el, {arg_expression});"
                    "})()"
                )

        return _Locator()

    async def evaluate(self, script: str, arg: object = None) -> object:
        expression = script
        source = script.strip().rstrip(";").rstrip()
        if source.startswith(("function", "async function")):
            # A function declaration string is an expression in Playwright's
            # evaluate API. Ask the JS parser before wrapping it; a declaration
            # followed by statements must still execute as one original program.
            candidate = "(" + source + "\n)"
            await self._client.send("Runtime.enable", timeout=5)
            compiled = await self._client.send("Runtime.compileScript", {
                "expression": candidate, "sourceURL": "", "persistScript": False}, timeout=10)
            if not isinstance(compiled, dict) or not compiled.get("exceptionDetails"):
                expression = candidate
        handles: set[str] = set()

        def checked_result(payload):
            result = payload.get("result") if isinstance(payload, dict) else {}
            details = payload.get("exceptionDetails") if isinstance(payload, dict) else None
            exception = details.get("exception") if isinstance(details, dict) else None
            for remote in (result, exception):
                if isinstance(remote, dict) and isinstance(remote.get("objectId"), str):
                    handles.add(remote["objectId"])
            if details or (isinstance(result, dict) and result.get("subtype") == "error"):
                error = exception if isinstance(exception, dict) else result
                raise RuntimeError(str(error.get("description") or error.get("value")
                    or (details.get("text") if isinstance(details, dict) else None) or "browser script failed"))
            return result if isinstance(result, dict) else {}

        try:
            result = checked_result(await self._client.send("Runtime.evaluate", {
                "expression": expression, "awaitPromise": True, "returnByValue": False}, timeout=10))
            object_id = result.get("objectId")
            if object_id:
                # Returning a function by value silently loses its result in
                # native CDP. Invoke the exact handle once, with its argument,
                # then serialize. Objects likewise need explicit serialization.
                parameters = {"objectId": object_id, "awaitPromise": True, "returnByValue": True,
                    "functionDeclaration": "function(arg) { return this(arg); }"
                        if result.get("type") == "function" else "function() { return this; }"}
                if result.get("type") == "function":
                    parameters["arguments"] = [{"value": arg}]
                result = checked_result(await self._client.send("Runtime.callFunctionOn", parameters, timeout=10))
            return result.get("value")
        finally:
            for object_id in handles:
                try:
                    await self._client.send("Runtime.releaseObject", {"objectId": object_id}, timeout=.1)
                except Exception:
                    pass

    async def wait_for_selector(self, selector: str, timeout: int) -> None:
        deadline = asyncio.get_running_loop().time() + (timeout / 1000)
        while True:
            exists = await self.evaluate(f"Boolean(document.querySelector({json.dumps(selector)}))")
            if exists:
                return
            if asyncio.get_running_loop().time() >= deadline:
                raise TimeoutError(f"Timed out waiting for selector {selector!r}")
            await asyncio.sleep(0.1)

    async def wait_for_url(self, url_pattern: str, timeout: int) -> None:
        deadline = asyncio.get_running_loop().time() + (timeout / 1000)
        while True:
            current = str(await self.evaluate("location.href") or "")
            if fnmatch.fnmatch(current, url_pattern):
                return
            if asyncio.get_running_loop().time() >= deadline:
                raise TimeoutError(f"Timed out waiting for URL {url_pattern!r}")
            await asyncio.sleep(0.1)

    async def wait_for_load_state(self, _state: str, timeout: int) -> None:
        try:
            await self._client.wait_event("Page.loadEventFired", timeout=max(0.1, timeout / 1000))
        except Exception:
            pass

    async def query_selector_all(self, selector: str) -> list[object]:
        items = await self.evaluate(
            "(() => Array.from(document.querySelectorAll("
            f"{json.dumps(selector)}"
            ")).slice(0, 50).map(el => ({"
            "tag: el.tagName.toLowerCase(), text: (el.innerText || '').trim(), href: el.getAttribute('href') || ''"
            "})))()"
        )
        if not isinstance(items, list):
            return []

        class _Element:
            def __init__(self, item: dict[str, object]) -> None:
                self.item = item

            async def inner_text(self) -> str:
                return str(self.item.get("text") or "")

            async def evaluate(self, _script: str) -> str:
                return str(self.item.get("tag") or "")

            async def get_attribute(self, name: str) -> str:
                return str(self.item.get(name) or "")

        return [_Element(item) for item in items if isinstance(item, dict)]

    async def layout_metrics(self) -> dict[str, int]:
        metrics = await self._client.send("Page.getLayoutMetrics", timeout=2)
        layout_viewport = metrics.get("layoutViewport") if isinstance(metrics.get("layoutViewport"), dict) else {}
        visual_viewport = metrics.get("visualViewport") if isinstance(metrics.get("visualViewport"), dict) else {}
        content_size = metrics.get("contentSize") if isinstance(metrics.get("contentSize"), dict) else {}
        viewport_width = int(layout_viewport.get("clientWidth") or visual_viewport.get("clientWidth") or 0)
        viewport_height = int(layout_viewport.get("clientHeight") or visual_viewport.get("clientHeight") or 0)
        document_width = int(content_size.get("width") or viewport_width or 0)
        document_height = int(content_size.get("height") or viewport_height or 0)
        return {
            "viewportWidth": max(0, viewport_width),
            "viewportHeight": max(0, viewport_height),
            "documentWidth": max(0, document_width),
            "documentHeight": max(0, document_height),
        }

    async def capture_screenshot(self, params: dict[str, object]) -> dict[str, object]:
        return await self._client.send("Page.captureScreenshot", params, timeout=8)

    async def bring_to_front(self) -> None:
        try:
            await self._client.send("Page.bringToFront", timeout=2)
        except Exception:
            pass

    async def close(self) -> None:
        if self._closed:
            return
        try:
            target_closed = False
            if self._close_target_on_close and self._cdp_url and self.target_id:
                target_closed = await _async_close_cdp_target(self._cdp_url, self.target_id)
            if self._close_target_on_close and not target_closed:
                await self._client.send("Page.close", timeout=2)
            self._closed = True
        finally:
            await self._client.close()


class _RawCDPContext:
    def __init__(self, cdp_url: str, targets: list[dict[str, object]]) -> None:
        self.cdp_url = cdp_url
        self.pages = [
            _RawCDPPage(
                target,
                cdp_url=cdp_url,
                close_target_on_close=target.get("_nullion_owned_target") is True,
            )
            for target in targets
            if target.get("webSocketDebuggerUrl")
        ]

    async def new_page(self) -> "_RawCDPPage":
        target = await _async_new_cdp_target(self.cdp_url)
        if not target or not target.get("webSocketDebuggerUrl"):
            raise RuntimeError("Connected to CDP, but could not create a new browser tab.")
        page = _RawCDPPage(
            target,
            cdp_url=self.cdp_url,
            close_target_on_close=True,
        )
        self.pages.append(page)
        return page


class _RawCDPBrowser:
    def __init__(self, cdp_url: str) -> None:
        self.cdp_url = cdp_url
        self.contexts: list[_RawCDPContext] = []

    def is_connected(self) -> bool:
        return True

    async def refresh(self) -> "_RawCDPBrowser":
        targets = await _async_page_targets_or_new(self.cdp_url)
        self.contexts = [_RawCDPContext(self.cdp_url, targets)]
        return self


class CDPBackend:
    """Attaches to a running Chrome or Brave window via the DevTools Protocol.

    The user can see every action in real time in their existing browser.
    Good for OAuth flows, sites that block headless browsers, and human-in-the-loop
    workflows where the operator wants to watch or intervene.
    """

    BACKEND_NAME = "cdp"
    _RECONNECT_PROBE_TIMEOUT = 5.0
    _RECONNECT_PROBE_CONCURRENCY = 8

    async def browser_task_connection(self, session_id):
        return self._cdp_url, True

    def __init__(self) -> None:
        _require_playwright()
        self._cdp_url = normalized_cdp_url()
        self._playwright = None
        self._browser: "Browser | _RawCDPBrowser | None" = None
        self._pages: dict[str, "Page | _RawCDPPage"] = {}
        self._page_target_ids: dict[str, str | None] = {}
        self._owned_page_ids: set[int] = set()
        self._closing_page_ids: set[int] = set()
        self._lock = asyncio.Lock()

    def _owned_pages(self) -> set[int]:
        owned_page_ids = getattr(self, "_owned_page_ids", None)
        if not isinstance(owned_page_ids, set):
            owned_page_ids = set()
            self._owned_page_ids = owned_page_ids
        return owned_page_ids

    def _page_targets(self) -> dict[str, str | None]:
        targets = getattr(self, '_page_target_ids', None)
        if not isinstance(targets, dict):
            targets = self._page_target_ids = {}
        return targets

    def _closing_pages(self) -> set[int]:
        pages=getattr(self,'_closing_page_ids',None)
        if not isinstance(pages,set):
            pages=set()
            self._closing_page_ids=pages
        return pages

    def _remember_backend_owned_pages(self, browser: "Browser | _RawCDPBrowser") -> None:
        owned_page_ids = self._owned_pages()
        for context in browser.contexts:
            for page in context.pages:
                if getattr(page, "_close_target_on_close", False) is True:
                    owned_page_ids.add(id(page))

    def _forget_raw_context_page(self, page: "Page | _RawCDPPage") -> None:
        browser = getattr(self, "_browser", None)
        if not isinstance(browser, _RawCDPBrowser):
            return
        for context in browser.contexts:
            context.pages[:] = [candidate for candidate in context.pages if candidate is not page]

    @staticmethod
    def _new_page_unsupported_error(exc: Exception) -> RuntimeError:
        return RuntimeError(
            "Connected to CDP, but this browser does not allow Playwright to create a new tab. "
            "Open a normal Chrome, Brave, or Edge tab in the remote-debugging browser and try again."
        )

    async def _ensure_raw_browser(self) -> "_RawCDPBrowser":
        browser = _RawCDPBrowser(self._cdp_url)
        self._browser = await browser.refresh()
        self._remember_backend_owned_pages(browser)
        return browser

    async def _stop_failed_playwright_connection(self, playwright) -> None:
        # Disconnect only this adapter's driver. Never close the borrowed
        # browser, and never let failed transport cleanup block raw-CDP recovery.
        try:
            stop = getattr(playwright, "stop", None)
            if callable(stop):
                await asyncio.wait_for(stop(), timeout=2)
        except Exception:
            pass
        finally:
            if self._playwright is playwright:
                self._playwright = None

    async def reconnect(self, session_id=None):
        # Detach only the dead transport; never close the borrowed browser.
        async with self._lock:
            old_urls = dict(getattr(self, "_reconnect_page_urls", {}))
            old_urls.update({key: _page_url(page) for key, page in self._pages.items()})
            targets = self._page_targets()
            owned_sessions = set(getattr(self, '_reconnect_owned_sessions', ()))
            for key, page in self._pages.items():
                # Raw pages expose their native identity directly. Playwright
                # identities were captured while the transport was alive.
                if target := getattr(page, 'target_id', None):
                    targets[key] = target
                if id(page) in self._owned_pages():
                    owned_sessions.add(key)
            self._reconnect_owned_sessions = owned_sessions
            self._reconnect_page_urls = old_urls
            if self._playwright is not None:
                await self._stop_failed_playwright_connection(self._playwright)
            self._browser = None
            self._pages.clear()
            self._owned_pages().clear()
            browser = await self._ensure_browser()
            current_targets = await self._reconnect_targets(browser)
            for key in tuple(old_urls):
                # A URL is not a tab identity: an unrelated user tab can have
                # the same URL after the original target disappears.
                matches = current_targets.get(targets.get(key), [])
                if len(matches) == 1:
                    self._pages[key] = matches[0]
                    if key in owned_sessions:
                        self._owned_pages().add(id(matches[0]))
                    self._reconnect_page_urls.pop(key, None)
                    owned_sessions.discard(key)
            if session_id in self._reconnect_page_urls:
                raise ConnectionError("The original browser page could not be identified after reconnecting")

    async def _reconnect_targets(self, browser):
        """Bound total identity discovery even in crowded or stalled browsers."""
        semaphore = asyncio.Semaphore(self._RECONNECT_PROBE_CONCURRENCY)
        async def identify(page):
            async with semaphore:
                return await self._page_target_id(page), page
        tasks = {asyncio.create_task(identify(page)) for context in browser.contexts
                 for page in context.pages if not page.is_closed()}
        current_targets = {}
        if not tasks:
            return current_targets
        try:
            done, _ = await asyncio.wait(tasks, timeout=self._RECONNECT_PROBE_TIMEOUT)
            for task in done:
                if not task.cancelled():
                    target, page = task.result()
                    if target:
                        current_targets.setdefault(target, []).append(page)
            return current_targets
        finally:
            pending = {task for task in tasks if not task.done()}
            for task in pending:
                task.cancel()
            if pending:
                # Detach the temporary page sessions concurrently. A broken
                # external transport cannot extend the whole recovery deadline.
                _, undrained = await asyncio.wait(pending, timeout=1.1)
                for task in undrained:
                    task.add_done_callback(lambda future: None if future.cancelled() else future.exception())

    async def _page_target_id(self, page):
        target = getattr(page, 'target_id', None)
        if isinstance(target, str) and target:
            return target
        context = getattr(page, 'context', None)
        create_session = getattr(context, 'new_cdp_session', None)
        if not callable(create_session):
            return None
        session = None
        try:
            session = await asyncio.wait_for(create_session(page), timeout=2)
            info = await asyncio.wait_for(session.send('Target.getTargetInfo'), timeout=2)
            target = info.get('targetInfo', {}).get('targetId')
            return target if isinstance(target, str) and target else None
        except Exception:
            return None  # Unidentified targets must never be recovered by URL.
        finally:
            if session is not None:
                try:
                    await asyncio.wait_for(session.detach(), timeout=1)
                except Exception:
                    pass

    async def _ensure_browser(self) -> "Browser | _RawCDPBrowser":
        if self._browser is None or not self._browser.is_connected():
            websocket_endpoint = urlparse(self._cdp_url).scheme in {'ws', 'wss'}
            if not websocket_endpoint:
                try:
                    await _async_cdp_targets(self._cdp_url)
                except OSError:
                    from nullion.plugins.browser_plugin.backends.auto_backend import reopen_configured_desktop_browser
                    if not await asyncio.to_thread(reopen_configured_desktop_browser, self._cdp_url):
                        raise
                    await _async_cdp_targets(self._cdp_url)
            pw = await async_playwright().__aenter__()
            self._playwright = pw
            try:
                self._browser = await asyncio.wait_for(
                    pw.chromium.connect_over_cdp(self._cdp_url),
                    timeout=5,
                )
            except asyncio.CancelledError:
                await self._stop_failed_playwright_connection(pw)
                raise
            except Exception as error:
                await self._stop_failed_playwright_connection(pw)
                if websocket_endpoint:
                    # REST target discovery is unavailable at a websocket URL.
                    raise ConnectionError('The configured browser websocket could not be connected') from error
                return await self._ensure_raw_browser()
        return self._browser

    async def _get_page(self, session_id: str) -> "Page | _RawCDPPage":
        async with self._lock:
            if session_id in getattr(self, "_reconnect_page_urls", {}):
                raise ConnectionError("The original browser page still needs to be reopened")
            owned_page_ids = self._owned_pages()
            closing_page_ids = self._closing_pages()
            cached = self._pages.get(session_id)
            if cached is not None and (cached.is_closed() or id(cached) in closing_page_ids):
                self._pages.pop(session_id, None)
                self._page_targets().pop(session_id, None)
                if cached.is_closed():
                    owned_page_ids.discard(id(cached))
                    self._forget_raw_context_page(cached)
            if session_id not in self._pages:
                browser = await self._ensure_browser()
                # Use the first existing context (the user's real browser session)
                contexts = browser.contexts
                if contexts:
                    ctx = contexts[0]
                else:
                    raise RuntimeError(
                        "Connected to CDP, but no visible browser context was available. "
                        "Open a normal Chrome, Brave, or Edge tab in the remote-debugging browser and try again."
                    )
                pages = [page for page in ctx.pages if not page.is_closed() and id(page) not in closing_page_ids]
                assigned_page_ids = {id(page) for page in self._pages.values()}
                unassigned_owned_pages = [
                    page
                    for page in pages
                    if id(page) in owned_page_ids and id(page) not in assigned_page_ids
                ]
                if session_id == DEFAULT_AGENT_BROWSER_SESSION_ID:
                    user_pages = [page for page in pages if id(page) not in owned_page_ids]
                    if user_pages:
                        self._pages[session_id] = user_pages[-1]
                    elif unassigned_owned_pages:
                        self._pages[session_id] = unassigned_owned_pages[-1]
                    else:
                        try:
                            page = await ctx.new_page()
                            owned_page_ids.add(id(page))
                            self._pages[session_id] = page
                        except Exception as exc:
                            message = str(exc)
                            if "Browser context management is not supported" in message:
                                raise self._new_page_unsupported_error(exc) from exc
                            raise
                else:
                    if unassigned_owned_pages:
                        self._pages[session_id] = unassigned_owned_pages[-1]
                    else:
                        try:
                            page = await ctx.new_page()
                            owned_page_ids.add(id(page))
                            self._pages[session_id] = page
                        except Exception as exc:
                            message = str(exc)
                            if "Browser context management is not supported" in message:
                                raise self._new_page_unsupported_error(exc) from exc
                            raise
            if session_id not in self._page_targets():
                self._page_targets()[session_id] = await self._page_target_id(self._pages[session_id])
        return self._pages[session_id]

    # ── BrowserBackend protocol ───────────────────────────────────────────────

    async def open(self, session_id: str) -> str:
        page = await self._get_page(session_id)
        try:
            await page.bring_to_front()
        except Exception:
            pass
        return f"Opened browser session {session_id} — visible in your browser"

    async def navigate(self, session_id: str, url: str) -> str:
        from nullion.plugins.browser_plugin.browser_session import goto_with_settled_failure
        page = await self._get_page(session_id)
        response = await goto_with_settled_failure(page, url)
        status = response.status if response else 0
        return f"Navigated to {url} (status {status}) — visible in your browser"

    async def click(self, session_id: str, selector: str, *, page=None) -> None:
        if page is not None:
            await page.click(selector, timeout=_CLICK_TIMEOUT_MS, no_wait_after=True)
            return
        await _click_with_dom_fallback(await self._get_page(session_id), selector)

    async def click_element(self, session_id: str, target: dict[str, object], *, page=None) -> None:
        wait_for_navigation = page is None
        page = page if page is not None else await self._get_page(session_id)
        if isinstance(page, _RawCDPPage):
            await page.click_target(target)
        elif _PLAYWRIGHT_AVAILABLE and isinstance(page, Page):
            await click_playwright_target(page, target, timeout_ms=_CLICK_TIMEOUT_MS,
                                          wait_for_navigation=wait_for_navigation)
        else:
            await _click_target_with_fallback(page, target)

    async def type_text(self, session_id: str, selector: str, text: str) -> None:
        page = await self._get_page(session_id)
        await _type_text_with_dom_fallback(page, selector, text)

    async def type_field(self, session_id: str, target: dict[str, object], text: str) -> None:
        page = await self._get_page(session_id)
        await _type_target_with_fallback(page, target, text)

    async def extract_text(self, session_id: str, selector: str | None) -> str:
        page = await self._get_page(session_id)
        if selector:
            el = page.locator(selector).first
            return await el.inner_text(timeout=5_000)
        return await page.inner_text("body")

    async def _layout_metrics(self, client: "CDPSession") -> dict[str, int]:
        metrics = await asyncio.wait_for(client.send("Page.getLayoutMetrics"), timeout=2)
        if not isinstance(metrics, dict):
            return {}
        layout_viewport = metrics.get("layoutViewport") if isinstance(metrics.get("layoutViewport"), dict) else {}
        visual_viewport = metrics.get("visualViewport") if isinstance(metrics.get("visualViewport"), dict) else {}
        content_size = metrics.get("contentSize") if isinstance(metrics.get("contentSize"), dict) else {}
        viewport_width = int(layout_viewport.get("clientWidth") or visual_viewport.get("clientWidth") or 0)
        viewport_height = int(layout_viewport.get("clientHeight") or visual_viewport.get("clientHeight") or 0)
        document_width = int(content_size.get("width") or viewport_width or 0)
        document_height = int(content_size.get("height") or viewport_height or 0)
        return {
            "viewportWidth": max(0, viewport_width),
            "viewportHeight": max(0, viewport_height),
            "documentWidth": max(0, document_width),
            "documentHeight": max(0, document_height),
        }

    async def screenshot(self, session_id: str, mode: str = "auto") -> BrowserScreenshotResult:
        page = await self._get_page(session_id)
        has_document_content=None
        if _page_url(page)=='about:blank':
            try:
                from ..browser_session import DOCUMENT_CONTENT_SCRIPT
                value=await page.evaluate(DOCUMENT_CONTENT_SCRIPT)
                has_document_content=value if type(value) is bool else None
            except Exception:
                pass
        client = None
        if isinstance(page, _RawCDPPage):
            await page.bring_to_front()
        else:
            client = await page.context.new_cdp_session(page)
            try:
                await asyncio.wait_for(client.send("Page.bringToFront"), timeout=2)
            except Exception:
                pass
        layout: dict[str, int] = {}
        try:
            if isinstance(page, _RawCDPPage):
                layout = await page.layout_metrics()
            else:
                layout = await self._layout_metrics(client)
        except Exception:
            layout = {}
        viewport_width = layout.get("viewportWidth")
        viewport_height = layout.get("viewportHeight")
        document_width = layout.get("documentWidth")
        document_height = layout.get("documentHeight")
        requested_mode = mode if mode in {"auto", "viewport", "full_page"} else "auto"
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
        params: dict[str, object] = {
            "format": "png",
            "captureBeyondViewport": full_page,
            "fromSurface": True,
        }
        if full_page and document_width and document_height:
            params["clip"] = {
                "x": 0,
                "y": 0,
                "width": document_width,
                "height": document_height,
                "scale": 1,
            }
        if isinstance(page, _RawCDPPage):
            payload = await page.capture_screenshot(params)
        else:
            payload = await asyncio.wait_for(
                client.send("Page.captureScreenshot", params),
                timeout=8,
            )
        data = payload.get("data") if isinstance(payload, dict) else None
        if not isinstance(data, str) or not data:
            raise RuntimeError("CDP did not return screenshot data.")
        page_url = _page_url(page)
        try:
            page_title = await page.evaluate("document.title")
        except Exception:
            page_title = None
        return BrowserScreenshotResult(
            data=base64.b64decode(data),
            mode="full_page" if full_page else "viewport",
            requested_mode=requested_mode,
            page_url=page_url,
            page_title=str(page_title or "") or None,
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
        if selector and not url_pattern and not text:
            await page.wait_for_selector(selector, timeout=timeout_ms)
            return
        if url_pattern and not selector and not text:
            await page.wait_for_url(url_pattern, timeout=timeout_ms)
            return
        if not selector and not url_pattern and not text:
            await page.wait_for_load_state("networkidle", timeout=timeout_ms)
            return
        deadline = asyncio.get_running_loop().time() + timeout
        while True:
            if selector:
                try:
                    exists = await page.evaluate(f"Boolean(document.querySelector({json.dumps(selector)}))")
                    if exists:
                        return
                except Exception:
                    pass
            if url_pattern:
                try:
                    current = str(await page.evaluate("location.href") or "")
                    if fnmatch.fnmatch(current, url_pattern):
                        return
                except Exception:
                    pass
            if text:
                try:
                    found = await page.evaluate(
                        "(() => (document.body?.innerText || '').toLowerCase().includes("
                        f"{json.dumps(text.lower())}"
                        "))()"
                    )
                    if found:
                        return
                except Exception:
                    pass
            if asyncio.get_running_loop().time() >= deadline:
                raise TimeoutError("Timed out waiting for any browser condition.")
            await asyncio.sleep(0.1)

    async def find(self, session_id: str, selector: str) -> list[dict[str, str]]:
        page = await self._get_page(session_id)
        elements = await page.query_selector_all(selector)
        results = []
        for el in elements[:50]:
            text = (await el.inner_text()).strip()
            tag = await el.evaluate("e => e.tagName.toLowerCase()")
            href = await el.get_attribute("href") or ""
            results.append({"tag": tag, "text": text[:200], "href": href,
                "text_length": len(text), "text_truncated": len(text) > 200,
                "total_matches": len(elements), "matches_truncated": len(elements) > 50})
        return results

    async def run_js(self, session_id: str, script: str) -> Any:
        page = await self._get_page(session_id)
        return await page.evaluate(script)

    async def post_saved_form(self, session_id, source_url, submission, option_value):
        from nullion.plugins.browser_plugin.browser_session import post_saved_browser_form

        page = await self._get_page(session_id)
        if isinstance(page, _RawCDPPage):
            if id(page) not in self._owned_pages():
                return {"reason": "submission_tab_not_owned", "not_dispatched": True}
            return await page.post_saved_form(source_url, submission, option_value)
        return await post_saved_browser_form(page, source_url, submission, option_value)

    async def start_action_observation(self, session_id: str):
        from nullion.plugins.browser_plugin.browser_observation import observe_playwright_network

        page = await self._get_page(session_id)
        if isinstance(page, _RawCDPPage):
            return await page.start_action_observation()
        return observe_playwright_network(page)

    async def close_session(self, session_id: str) -> bool:
        async with self._lock:
            page = self._pages.get(session_id)
            if page is not None:
                # Closing a CDP target involves async transport IO. It must
                # remain unavailable to other sessions until that IO finishes;
                # otherwise the next parallel read can borrow a closing tab.
                self._closing_pages().add(id(page))
        if page:
            try:
                await page.close()
                async with self._lock:
                    if self._pages.get(session_id) is page:
                        self._pages.pop(session_id, None)
                        self._page_targets().pop(session_id, None)
                    self._owned_pages().discard(id(page))
                    self._forget_raw_context_page(page)
            finally:
                async with self._lock:
                    self._closing_pages().discard(id(page))
            return True
        return False

    async def shutdown(self) -> None:
        owned_page_ids = self._owned_pages()
        for session_id, page in list(self._pages.items()):
            if id(page) in owned_page_ids:
                await self.close_session(session_id)
                continue
            async with self._lock:
                if self._pages.get(session_id) is page:
                    self._pages.pop(session_id, None)
            if isinstance(page, _RawCDPPage):
                try:
                    await page.close()
                except Exception:
                    pass
                finally:
                    self._forget_raw_context_page(page)
        current_browser = getattr(self, "_browser", None)
        raw_browser = current_browser if isinstance(current_browser, _RawCDPBrowser) else None
        if raw_browser is not None:
            for context in raw_browser.contexts:
                for page in list(context.pages):
                    try:
                        await page.close()
                    except Exception:
                        pass
                    finally:
                        owned_page_ids.discard(id(page))
                context.pages.clear()
        # Detach from the user's browser without closing borrowed tabs or the browser itself.
        if self._playwright:
            try:
                stop = getattr(self._playwright, "stop", None)
                if callable(stop):
                    await stop()
            except Exception:
                pass
            finally:
                self._playwright = None
        self._pages.clear()
        self._page_targets().clear()
        getattr(self, '_reconnect_page_urls', {}).clear()
        getattr(self, '_reconnect_owned_sessions', set()).clear()
        owned_page_ids.clear()
        self._browser = None
