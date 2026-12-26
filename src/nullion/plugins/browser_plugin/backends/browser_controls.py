"""Shared control operations for attached and locally launched Playwright pages."""
from __future__ import annotations

import asyncio
import json
import re
from typing import Any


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


async def _maybe_await(value: Any) -> Any:
    if asyncio.iscoroutine(value):
        return await value
    return value


def _first_locator(locator: Any) -> Any:
    first = getattr(locator, "first", None)
    if callable(first):
        return first()
    return first or locator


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
    if any(target.get(key) for key in semantic_keys):
        semantic = {key: value for key, value in target.items() if key != "selector"}
        variants.append(semantic)
        return variants
    # A name without a role also resolves to get_by_text. Try each locator once.
    variants.extend({key: selector} for key in ("label", "placeholder", "text"))
    return variants


def _is_generic_field_target(target: dict[str, object]) -> bool:
    semantic_keys = ("label", "placeholder", "role", "name", "text")
    if any(str(target.get(key) or "").strip() for key in semantic_keys):
        return False
    selector = str(target.get("selector") or "").strip().lower()
    return selector in {"input", "textarea", "select", "[role=combobox]", "[role='combobox']", '[role="combobox"]'}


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


_CLICK_TIMEOUT_MS = 5_000


async def _click_with_dom_fallback(page: Any, selector: str) -> None:
    """Compatibility for unbound page selectors. Bound actions use one navigation-aware click."""
    try:
        try:
            await _maybe_await(page.click(selector, timeout=_CLICK_TIMEOUT_MS))
        except TypeError:
            await _maybe_await(page.click(selector))
        return
    except Exception as exc:
        original = exc
    locate = getattr(page, "locator", None)
    if callable(locate):
        try:
            await _maybe_await(locate(selector).click(force=True, timeout=_CLICK_TIMEOUT_MS))
            return
        except Exception:
            pass
        try:
            await _maybe_await(locate(selector).dispatch_event("click", timeout=_CLICK_TIMEOUT_MS))
            return
        except Exception:
            pass
    try:
        await _maybe_await(page.evaluate(_dom_click_script(selector)))
    except Exception:
        raise original


class PageOperations:
    """Selector operations on the Playwright page owned by either connection adapter."""

    async def click(self, session_id: str, selector: str, *, page=None) -> None:
        if page is not None:
            await page.click(selector, timeout=_CLICK_TIMEOUT_MS, no_wait_after=True)
            return
        await _click_with_dom_fallback(await self._get_page(session_id), selector)

    async def wait_for_document_load(self, session_id, timeout, *, controls=False):
        from ..browser_observation import wait_for_document

        # A readiness hint observes an existing tab. It must never create or
        # attach to a new one, especially during cancellation recovery.
        page = self._pages.get(session_id)
        if page is not None and not page.is_closed() and page.url != "about:blank":
            await wait_for_document(page, timeout, controls=controls)

    async def capture_text_scope(self, session_id: str, selector: str, script: str):
        page = await self._get_page(session_id)
        return await page.locator(selector).first.evaluate(script, timeout=5000)

    async def extract_text(self, session_id: str, selector: str | None) -> str:
        page = await self._get_page(session_id)
        if selector:
            el = page.locator(selector).first
            return await el.inner_text(timeout=5_000)
        return await page.inner_text("body")

    async def find(self, session_id: str, selector: str) -> list[dict[str, str]]:
        page = await self._get_page(session_id)
        elements = await page.query_selector_all(selector)
        results = []
        for el in elements[:50]:  # cap at 50
            text = (await el.inner_text()).strip()
            tag = await el.evaluate("e => e.tagName.toLowerCase()")
            href = await el.get_attribute("href") or ""
            results.append({"tag": tag, "text": text[:200], "href": href,
                "text_length": len(text), "text_truncated": len(text) > 200,
                "total_matches": len(elements), "matches_truncated": len(elements) > 50})
        return results
