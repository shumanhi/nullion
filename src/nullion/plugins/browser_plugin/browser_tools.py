"""Browser plugin — tool implementations (backend-agnostic)."""
from __future__ import annotations

import asyncio
import hashlib
import inspect
import io
import json
import logging
import os
import re
import threading
import time
import weakref
from dataclasses import replace
from functools import partial, wraps
from pathlib import Path
from typing import Any
from urllib.parse import urlparse
from urllib.request import url2pathname

from nullion.artifacts import artifact_path_for_generated_workspace_file, path_is_within
from nullion.plugins.browser_plugin.browser_config import DEFAULT_AGENT_BROWSER_SESSION_ID
from nullion.browser_capture_contract import FORM_ACTIONS, PAGE_MUTATIONS, SNAPSHOT_ACTIONS
from nullion.plugins.browser_plugin.browser_observation import (
    ACTION_LANDMARK_KEYS,
    CONTROL_DOM,
    CONTROL_VALUE,
    DEFAULT_ACTION_OBSERVATION_SECONDS,
    DOCUMENT_READY_SECONDS,
    PRIVATE_CONTROL_SELECTOR as _PRIVATE_CONTROL_SELECTOR,
    ENTRY_NOTE,
    RENDERED_TEXT,
    CHOICE_ROLES,
    details_to_send_script,
)
from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy, BrowserPolicyViolation
from nullion.plugins.browser_plugin.browser_session import BrowserBackend, BrowserScreenshotResult, BrowserSessionPool
from nullion.tools import _flow_context_is_scheduled_task_run, ToolInvocation, ToolResult, tool_execution_cancelled, tool_execution_remaining_seconds
from nullion.workspace_storage import workspace_storage_roots_for_principal

logger = logging.getLogger(__name__)

BROWSER_ITEM_FIELDS = ("title", "url", "canonical_url", "compact_text", "link_text", "section_heading",
                       "image_url", "image_alt", "image_width", "image_height", "price_text",
                       "price_candidates", "numeric_snippets", "url_path_depth", "date_time", "venue")


def _ok(invocation: ToolInvocation, output: dict[str, Any]) -> ToolResult:
    return ToolResult(
        invocation_id=invocation.invocation_id,
        tool_name=invocation.tool_name,
        status="completed",
        output=output,
    )


def _fail(invocation: ToolInvocation, message: str, output: dict[str, Any] | None = None) -> ToolResult:
    return ToolResult(
        invocation_id=invocation.invocation_id,
        tool_name=invocation.tool_name,
        status="failed",
        output=output or {},
        error=message,
    )


def _interrupted_control(invocation, session_id, result):
    return _fail(invocation, "The control changed during the action.", {
        "session_id": session_id, "result": result, "reason": result["reason"], "executed": True,
        "recovery": {"kind": "inspect_current_state", "tool_names": ["browser_snapshot"],
                     "next_step": "Inspect the same tab before acting again."},
    })


def _browser_failure_output(exc: BaseException) -> dict[str, object]:
    from urllib.error import HTTPError

    if isinstance(exc, HTTPError):
        return {"failure_reason": "source_error", "failure_scope": "source", "status_code": exc.code}
    from nullion.plugins.browser_plugin.backends.session_recovery import BrowserRecoveryRequired
    if isinstance(exc, BrowserRecoveryRequired):
        return exc.recovery_output()
    # Preserve native transport facts for callers without parsing error prose.
    cause = getattr(exc, "reason", exc)
    timeout = isinstance(cause, TimeoutError)
    if not timeout:
        try:
            from playwright.async_api import TimeoutError as PlaywrightTimeoutError
        except ImportError:
            pass  # Optional browser dependency; no provider prose is classified.
        else:
            timeout = isinstance(cause, PlaywrightTimeoutError)
    reason = ("browser_connection_unavailable" if isinstance(cause, ConnectionError)
              else "source_timeout" if timeout else "source_error")
    # A native page-operation deadline does not establish that navigation or
    # extraction is unavailable for every other source in the same request.
    return {"failure_reason": reason, **({"failure_scope": "invocation"} if timeout else {})}


def _compact_failure_message(message: object, *, max_chars: int = 360) -> str:
    text = re.sub(r"\s+", " ", str(message or "")).strip()
    if len(text) <= max_chars:
        return text
    return text[: max_chars - 1].rstrip() + "…"


def _browser_failure_reason(message: object) -> str:
    text = str(message or "").lower()
    if "not editable" in text:
        return "field_not_editable"
    if "not visible" in text or "hidden" in text:
        return "field_not_visible"
    if "not found" in text or "no matching" in text or "waiting for locator" in text:
        return "field_not_found"
    if "timeout" in text or "timed out" in text:
        return "field_timeout"
    return "browser_action_failed"


def _resize_browser_screenshot_to_layout_pixels(
    png_bytes: bytes,
    *,
    mode: str,
    viewport_width: int | None,
    viewport_height: int | None,
    document_width: int | None,
    document_height: int | None,
) -> tuple[bytes, dict[str, object]]:
    """Normalize high-DPI browser screenshots to their reported layout size."""

    try:
        from PIL import Image
        from nullion.picture_files import open_picture
    except Exception:
        return png_bytes, {}
    try:
        with open_picture(io.BytesIO(png_bytes)) as image:
            actual_width, actual_height = image.size
            if mode == "full_page":
                target_width = int(document_width or 0)
                target_height = int(document_height or 0)
            else:
                target_width = int(viewport_width or 0)
                target_height = int(viewport_height or 0)
            if target_width <= 0 or target_height <= 0:
                return png_bytes, {"image_width": actual_width, "image_height": actual_height}
            width_ratio = actual_width / target_width
            height_ratio = actual_height / target_height
            high_dpi = width_ratio > 1.25 and height_ratio > 1.25 and abs(width_ratio - height_ratio) <= 0.25
            if not high_dpi:
                return png_bytes, {"image_width": actual_width, "image_height": actual_height}
            resized = image.convert("RGBA").resize((target_width, target_height), Image.Resampling.LANCZOS)
            output = io.BytesIO()
            resized.save(output, format="PNG", optimize=True)
            return output.getvalue(), {
                "image_width": target_width,
                "image_height": target_height,
                "original_image_width": actual_width,
                "original_image_height": actual_height,
                "normalized_device_scale_factor": round((width_ratio + height_ratio) / 2, 3),
            }
    except Exception:
        return png_bytes, {}


def _int_metadata_value(metadata: dict[str, object], key: str) -> int | None:
    value = metadata.get(key)
    return value if isinstance(value, int) else None


_BROWSER_LOOP: asyncio.AbstractEventLoop | None = None
_BROWSER_LOOP_THREAD: threading.Thread | None = None
_BROWSER_LOOP_LOCK = threading.Lock()

# Cap concurrent browser-tool calls so that a flood of parallel agent tasks
# fails fast instead of starving the worker thread pool.
_MAX_CONCURRENT_BROWSER_OPS = 8
_BROWSER_SEMAPHORE = threading.Semaphore(_MAX_CONCURRENT_BROWSER_OPS)
_LOCAL_PREVIEW_SUFFIXES = frozenset({".html", ".htm", ".pdf"})
_ACTIVE_BROWSER_SESSION_TTL_SECONDS = 10 * 60


def _rendered_native_select_label_script() -> str:
    """Recognize an opaque UI label backed by a transparent native select."""
    return r"""
  const renderedOptionLabel = (node) => {
    const forbidden = privateOrHidden + ',select,input,textarea,option';
    const walker = document.createTreeWalker(node, NodeFilter.SHOW_TEXT);
    const fragments = [];
    let count = 0;
    while (walker.nextNode()) {
      if (++count > 24) return '';
      const text = walker.currentNode;
      const parent = text.parentElement;
      if (parent && !parent.closest(forbidden) && visible(parent)
          && window.getComputedStyle(parent).opacity !== '0'
          && (!parent.checkVisibility || parent.checkVisibility({opacityProperty: true, visibilityProperty: true})))
        fragments.push(text.nodeValue);
    }
    return textOf(fragments.join(''));
  };
  const nativeSelectLabel = (el) => {
    if (el.tagName !== 'SELECT' || el.multiple || composedClosest(el, privateOrHidden) || el.selectedOptions.length !== 1)
      return '';
    const option = el.selectedOptions[0];
    if (option.closest(privateOrHidden)) return '';
    const label = textOf(option.label || option.textContent);
    return label.length <= 160 ? label : '';
  };
  const renderedNativeSelectLabel = (el, visibleControl = visible) => {
    const label = nativeSelectLabel(el);
    if (!label || !visibleControl(el) || window.getComputedStyle(el).opacity !== '0') return '';
    const siblings = Array.from(el.parentElement?.children || []).slice(0, 12);
    return siblings.some(node => node !== el && visible(node) && renderedOptionLabel(node) === label)
      ? label : '';
  };
"""


def _browser_snapshot_script(*, max_elements: int = 120, prefer_content_controls: bool = False,
                             scope_selector: str | None = None) -> str:
    return f"""
(() => {{
  {CONTROL_DOM}
  const maxElements = {int(max_elements)};
  const scopeSelector = {json.dumps(scope_selector or '')};
  const selector = [
    'a[href]', 'button', 'input', 'textarea', 'select', 'summary',
    '[role]', '[contenteditable="true"]', '[tabindex]:not([tabindex="-1"])'
  ].join(',');
  const textOf = (value) => (value || '').replace(/\\s+/g, ' ').trim();
  const visible = (el) => {{
    const style = window.getComputedStyle(el);
    const rect = el.getBoundingClientRect();
    return style.visibility !== 'hidden' && style.display !== 'none' && rect.width > 0 && rect.height > 0;
  }};
  let scope = document;
  if (scopeSelector) {{
    let matches;
    try {{ matches = controlNodes(document, scopeSelector).filter(visible); }}
    catch {{ return {{url: location.href, scope_found: false, scope_reason: 'invalid_selector'}}; }}
    if (matches.length !== 1) return {{url: location.href, scope_found: false,
      scope_reason: matches.length ? 'ambiguous_scope' : 'missing_scope'}};
    scope = matches[0];
  }}
  const includeHiddenEditable = (el) => {{
    const style = window.getComputedStyle(el);
    const rect = el.getBoundingClientRect();
    const hasName = Boolean(
      el.getAttribute('aria-label') || el.getAttribute('placeholder') ||
      el.getAttribute('name') || (el.labels && el.labels.length)
    );
    return hasName && style.display !== 'none' && rect.width > 0 && rect.height > 0;
  }};
  const labelFor = el => textOf(controlLabel(el) || el.getAttribute('placeholder')
    || el.getAttribute('title') || el.getAttribute('name'));
  const roleFor = (el) => {{
    const explicit = el.getAttribute('role');
    if (explicit) return explicit;
    const tag = el.tagName.toLowerCase();
    const type = (el.getAttribute('type') || '').toLowerCase();
    if (tag === 'a') return 'link';
    if (tag === 'button' || type === 'button' || type === 'submit') return 'button';
    if (tag === 'select') return 'combobox';
    if (tag === 'textarea') return 'textbox';
    if (tag === 'input') return type === 'checkbox' ? 'checkbox' : type === 'radio' ? 'radio' : 'textbox';
    if (el.isContentEditable) return 'textbox';
    return '';
  }};
  const editable = (el) => {{
    const tag = el.tagName.toLowerCase();
    const type = (el.getAttribute('type') || '').toLowerCase();
    return el.isContentEditable || tag === 'textarea' || tag === 'select' ||
      (tag === 'input' && !['button', 'submit', 'reset', 'checkbox', 'radio', 'file', 'hidden'].includes(type));
  }};
  const disabled = disabledControl;
  {_rendered_native_select_label_script()}
  const selectedLabel = (el, canReadValue) => canReadValue ? nativeSelectLabel(el) : renderedNativeSelectLabel(el);
  const interactionGroup = 'dialog[open],[role="dialog"],[role="grid"],[role="listbox"],[role="menu"],[popover]';
  const focused = activeControl();
  const explicitGroups = Array.from(document.querySelectorAll('dialog[open],[aria-modal="true"],[popover]')).filter(visible);
  const linkedGroups = activePopupRoots(focused);
  const foregroundGroups = [...explicitGroups, ...linkedGroups];
  const activeGroup = composedClosest(focused, interactionGroup);
  if (activeGroup) foregroundGroups.push(activeGroup);
  const groupFor = (node) => foregroundGroups.find(group => controlWithin(node, group)) || composedClosest(node, interactionGroup);
  const elements = [];
  let nodes = controlNodes(scope, selector);
  if (scope !== document && scope.matches(selector)) nodes.unshift(scope);
  const formSelector = 'form,[role="form"]';
  const contentRoot = scope !== document ? scope : document.querySelector('main,[role="main"]') || document.body;
  const primaryForms = Array.from(contentRoot?.querySelectorAll(formSelector) || []).filter(form =>
    visible(form) && !form.closest('header,nav,footer,aside,[role="navigation"],[role="banner"],[role="contentinfo"]') &&
    [...form.querySelectorAll('input:not([type="hidden"]),select,textarea,[role="combobox"]')]
      .some(node => visible(node) && !node.matches(privateOrHidden)));
  if (contentRoot?.matches(formSelector) && visible(contentRoot)) primaryForms.unshift(contentRoot);
  const primaryControl = node => primaryForms.includes(node.form || node.closest(formSelector));
  if ({json.dumps(prefer_content_controls)} || scopeSelector || foregroundGroups.length || primaryForms.length) {{
    const chrome = 'header,nav,footer,aside,[role="navigation"],[role="banner"],[role="contentinfo"]';
    const choices = new Set(['button', 'combobox', 'listbox', 'option', 'checkbox', 'radio', 'searchbox', 'tab']);
    const groups = [[], [], [], [], []];
    for (const node of nodes) {{
      const namedChoice = choices.has(roleFor(node)) && (labelFor(node) || textOf(controlText(node)));
      const siteChrome = composedClosest(node, chrome) && !composedClosest(node, 'main,[role="main"]');
      const group = groupFor(node);
      groups[group && foregroundGroups.includes(group) ? 0 : siteChrome ? 4
        : primaryControl(node) || namedChoice ? 1 : group ? 3 : 2].push(node);
    }}
    nodes = groups.flat();
  }}
  for (const el of nodes) {{
    const hidden = composedClosest(el, unavailable);
    if (hidden && hidden !== el) continue;
    const isEditable = editable(el);
    const isVisible = !hidden && visible(el);
    if (!isVisible && !(isEditable && includeHiddenEditable(el))) continue;
    markControl(el);
    const rect = el.getBoundingClientRect();
    const canReadValue = isVisible && !el.matches({json.dumps(_PRIVATE_CONTROL_SELECTOR)})
      && (!el.checkVisibility || el.checkVisibility({{opacityProperty: true, visibilityProperty: true}}));
    const selected = selectedLabel(el, canReadValue);
    const options = scopeSelector && canReadValue && el.tagName === 'SELECT' && !composedClosest(el, privateOrHidden)
      ? Array.from(el.options).slice(0, 64).filter(option => !option.closest(privateOrHidden))
        .map(option => ({{label: textOf(option.label || option.textContent).slice(0, 100),
          ...(disabled(option) || (option.parentElement?.tagName === 'OPTGROUP' && disabled(option.parentElement))
              ? {{disabled: true}} : {{}})}})) : [];
    const group = groupFor(el);
    let groupLabel = '';
    if (group) {{
      for (let parent = el.parentElement; parent && group.contains(parent); parent = parent.parentElement) {{
        if (parent.matches(interactionGroup + ',[role="group"]') && (groupLabel = labelFor(parent))) break;
      }}
      if (!groupLabel) groupLabel = labelFor(group);
    }}
    elements.push({{
      element_id: el.dataset.nullionEid,
      tag: el.tagName.toLowerCase(),
      role: roleFor(el),
      label: labelFor(el),
      text: canReadValue ? textOf(controlText(el)).slice(0, 240) : '',
      value: canReadValue ? (({CONTROL_VALUE})(el) ?? '') : '',
      selected: selectedState(el),
      ...(selected ? {{selected_option_text: selected}} : {{}}),
      ...(options.length ? {{native_options: options, native_option_count: el.options.length}} : {{}}),
      placeholder: el.getAttribute('placeholder') || '',
      name: el.getAttribute('name') || '',
      type: el.getAttribute('type') || '',
      href: el.tagName.toLowerCase() === 'a' ? el.href : '',
      form_action: el.form ? el.form.action : '',
      form_method: el.form ? el.form.method : '',
      native_type: 'type' in el ? el.type : '',
      ...(primaryControl(el) ? {{in_primary_form: true}} : {{}}),
      has_inline_click_handler: Boolean(el.getAttribute('onclick')),
      visible: isVisible
        && (!el.checkVisibility || el.checkVisibility({{opacityProperty: true, visibilityProperty: true}})),
      disabled: disabled(el),
      editable: isEditable,
      ...(isEditable && (el.required || el.getAttribute('aria-required') === 'true') ? {{required: true}} : {{}}),
      ...(isEditable && el.getAttribute('aria-invalid') === 'true' ? {{invalid: true}} : {{}}),
      expanded: el.getAttribute('aria-expanded'),
      aria_controls: el.getAttribute('aria-controls') || el.getAttribute('aria-owns') || '',
      aria_haspopup: el.getAttribute('aria-haspopup') || '',
      ...(groupLabel ? {{interaction_group: groupLabel.slice(0, 120)}} : {{}}),
      ...(group && foregroundGroups.includes(group) ? {{in_interaction_group: true}} : {{}}),
      checked: 'checked' in el ? Boolean(el.checked) : undefined,
      rect: {{
        x: Math.round(rect.x), y: Math.round(rect.y),
        width: Math.round(rect.width), height: Math.round(rect.height)
      }}
    }});
    if (elements.length >= maxElements) break;
  }}
  const active = focused?.dataset?.nullionEid || '';
  // Read-only region locators let a source repair use observed DOM structure
  // rather than invent a selector from visible text or control labels.
  const locator = (el) => {{
    const parts = [];
    for (let node = el; node && node.nodeType === 1; node = node.parentElement) {{
      if (node.id && document.querySelectorAll('#' + CSS.escape(node.id)).length === 1) {{
        parts.unshift('#' + CSS.escape(node.id));
        break;
      }}
      const tag = node.tagName.toLowerCase();
      const peers = node.parentElement ? Array.from(node.parentElement.children).filter(peer => peer.tagName === node.tagName) : [node];
      parts.unshift(tag + (peers.length > 1 ? ':nth-of-type(' + (peers.indexOf(node) + 1) + ')' : ''));
      if (tag === 'body') break;
    }}
    return parts.join(' > ');
  }};
  const regions = Array.from(scope.querySelectorAll('form,fieldset,[role="form"],main,section,article,[role="main"],[role="region"],[role="list"],table'))
    .filter(visible).slice(0, 30).map(el => ({{
      selector: locator(el), tag: el.tagName.toLowerCase(),
      label: textOf(el.getAttribute('aria-label') || '').slice(0, 160),
      headings: Array.from(el.querySelectorAll('h1,h2,h3,h4,h5,h6,[role="heading"]')).filter(visible)
        .slice(0, 8).map(heading => textOf(heading.innerText || heading.textContent).slice(0, 160)),
      link_count: el.querySelectorAll('a[href]').length,
    }}));
  const headings = Array.from(document.querySelectorAll('h1,h2,h3,h4,h5,h6,[role="heading"]'))
    .filter(visible).slice(0, 30).map(el => ({{selector: locator(el), tag: el.tagName.toLowerCase(),
      text: textOf(el.innerText || el.textContent).slice(0, 200)}}));
  // Keep linked record headings visible even when menus fill the control budget.
  const headingLinks = document.createElement('div');
  const destinations = new Set();
  let headingCount = 0;
  for (const heading of document.querySelectorAll('h1,h2,h3,[role="heading"]')) {{
    if (!visible(heading) || heading.closest('header,nav,footer,[role="navigation"]')) continue;
    const anchors = [...heading.querySelectorAll('a[href]')];
    const parentLink = heading.closest('a[href]');
    if (parentLink) anchors.push(parentLink);
    const links = anchors.filter(anchor => visible(anchor) && !anchor.hasAttribute('download')
      && ['https:', 'http:'].includes(anchor.protocol) && anchor.href.length <= 1024);
    const title = textOf(heading.innerText).slice(0, 220);
    if (title && links.length === 1) {{
      headingCount++;
      // Keep the first window and reserve space for distinct destinations.
      if (headingCount > 6 && (destinations.has(links[0].href) || destinations.size >= 6)) continue;
      destinations.add(links[0].href);
      const link = headingLinks.appendChild(document.createElement('a'));
      link.href = links[0].href;
      link.setAttribute('data-rendered', title);
    }}
  }}
  // A control inventory alone misses visible prerequisites written as prose.
  const dialog = composedClosest(focused, dialogSelector);
  const body = !scopeSelector && dialog && visiblePopup(dialog) ? dialog : contentRoot;
  {RENDERED_TEXT}
  const skip = privateOrHidden + ',header,nav,footer,[role="navigation"],[contenteditable],'
    + 'script,style,noscript,select,option,textarea,input,button,[role="button"],[role="option"]';
  const textRecords = {{}};
  const excerpt = renderedText(body, skip, 1800, 4096, 18, textRecords);
  const dataRows = [];
  if ({json.dumps(prefer_content_controls)}) {{
    for (const row of document.querySelectorAll('tr,[role="row"]')) {{
      if (!visible(row) || row.closest('header,nav,footer,[inert],[aria-hidden="true"],[role="navigation"]')
          || (row.checkVisibility && !row.checkVisibility({{opacityProperty: true, visibilityProperty: true}}))) continue;
      const text = textOf(row.innerText);
      if (text && text.length <= 300) dataRows.push(text);
      if (dataRows.length === 6) break;
    }}
  }}
  {ENTRY_NOTE}
  const entryRows = [];
  for (const list of new Set(Array.from(scope.querySelectorAll(entryTag)).map(el => el.parentElement))) {{
    if (!list || list.closest('header,nav,footer,[role="navigation"]')) continue;
    const entries = Array.from(list.children).filter(el => el.matches(entryTag) && visible(el)
      && !el.closest(privateOrHidden) && textOf(el.innerText))
      .map(el => ({{el, note: entryNote(el), off: el.getAttribute('aria-disabled') === 'true'}}));
    // Entries without a note stay in, so they can be compared with the marked ones.
    if (entries.some(row => row.note || row.off)) entryRows.push(...entries);
  }}
  // Unmarked entries come first. What does not fit is counted, never dropped silently.
  const isMarked = row => Boolean(row.note || row.off);
  const markedItems = [];
  let markedChars = 0;
  for (const {{el, note, off}} of [...entryRows.filter(row => !isMarked(row)), ...entryRows.filter(isMarked)]) {{
    const controls = Array.from(el.querySelectorAll(selector)).filter(node => visible(node) && !disabled(node))
      .slice(0, 3).map(node => (labelFor(node) || textOf(controlText(node)) || roleFor(node)).slice(0, 40));
    const row = {{text: textOf(el.innerText).slice(0, 100),
      ...(note ? {{state_note: note}} : {{}}), ...(off ? {{disabled: true}} : {{}}),
      ...(typeof el.className === 'string' && textOf(el.className) ? {{state_class: textOf(el.className).slice(0, 60)}} : {{}}),
      controls}};
    markedChars += JSON.stringify(row).length;
    if (markedChars > 4000) break;
    markedItems.push(row);
  }}
  const controlSelections = elements.filter((item) => item.selected_option_text).slice(0, 8)
    .map(({{element_id, label, selected_option_text}}) => ({{element_id, label, selected_option_text}}));
  const embeddedDocuments = new Map();
  const recordEmbeddedDocument = (url, title, source) => {{
    if (!url || url.length > 1000 || !/^https?:\\/\\//i.test(url) || url === location.href) return;
    let parsed;
    try {{ parsed = new URL(url); }} catch {{ return; }}
    if (parsed.username || parsed.password || embeddedDocuments.has(url) || embeddedDocuments.size >= 4) return;
    embeddedDocuments.set(url, {{url, title, source}});
  }};
  for (const frame of document.querySelectorAll('iframe,frame')) {{
    if (!visible(frame) || frame.closest('[inert],[aria-hidden="true"]') ||
        (frame.checkVisibility && !frame.checkVisibility({{opacityProperty: true, visibilityProperty: true}}))) continue;
    const loadedUrl = frame.contentDocument?.URL;
    const declaredUrl = frame.hasAttribute('src') && !frame.hasAttribute('srcdoc') ? frame.src : '';
    const title = textOf(frame.title || frame.getAttribute('aria-label')).slice(0, 120);
    if (declaredUrl !== loadedUrl) recordEmbeddedDocument(declaredUrl, title, 'declared_source');
    recordEmbeddedDocument(loadedUrl, title, 'active_document');
    if (embeddedDocuments.size >= 4) break;
  }}
  return {{url: location.href, title: document.title, active_element_id: active, element_count: elements.length,
    page_text_excerpt: excerpt, elements, regions, headings,
    ...(Object.keys(textRecords).length ? {{text_records: textRecords}} : {{}}),
    ...(controlSelections.length ? {{control_selections: controlSelections}} : {{}}),
    heading_markup: headingLinks.innerHTML, heading_count: headingCount,
    ...(scopeSelector ? {{scope_selector: scopeSelector}} : {{}}),
    ...(embeddedDocuments.size ? {{embedded_documents: Array.from(embeddedDocuments.values())}} : {{}}),
    ...(entryRows.length ? {{marked_items: markedItems, marked_items_omitted: entryRows.length - markedItems.length}} : {{}}),
    ...(dataRows.length ? {{visible_data_rows: dataRows}} : {{}})}};
}})()
"""


def _browser_extract_items_script(*, max_items: int = 30, selector: str | None = None,
                                  section_heading: str | None = None, listing_candidates: bool = False) -> str:
    from .crawl4ai_records import CAPTURE_TIMES

    return f"""
(() => {{
  {CAPTURE_TIMES}
  const maxItems = Math.max(1, Math.min(100, {int(max_items)}));
  const rootSelector = {json.dumps(selector or "")};
  const wantedHeading = {json.dumps(section_heading or "")};
  const listingCandidates = {json.dumps(listing_candidates)};
  const textOf = (value, limit = 360) => (value || '').replace(/\\s+/g, ' ').trim().slice(0, limit);
  const visible = (el) => {{
    if (!el) return false;
    const rect = el.getBoundingClientRect();
    if (rect.width <= 0 || rect.height <= 0) return false;
    if (el.checkVisibility) {{
      return el.checkVisibility({{opacityProperty: true, visibilityProperty: true}});
    }}
    if (window.getComputedStyle(el).visibility !== 'visible') return false;
    for (let node = el; node; node = node.parentElement) {{
      const style = window.getComputedStyle(node);
      if (Number(style.opacity) === 0 || style.contentVisibility === 'hidden') return false;
    }}
    return true;
  }};
  const absoluteUrl = (value) => {{
    if (!String(value || '').trim()) return '';
    try {{
      const url = new URL(String(value || ''), location.href);
      if (!['http:', 'https:'].includes(url.protocol)) return '';
      return url.href;
    }} catch (_) {{
      return '';
    }}
  }};
  const pathDepth = (url) => {{
    try {{
      return new URL(url).pathname.split('/').filter(Boolean).length;
    }} catch (_) {{
      return 0;
    }}
  }};
  const nestedHttpUrl = (value) => {{
    const raw = String(value || '');
    const candidates = [];
    const looksLikeNestedUrl = (candidate) => {{
      const text = String(candidate || '').trim();
      return /^https?:\\/\\//i.test(text) || /^\\/(?!\\/)/.test(text) || /^\\/\\/[^/]/.test(text);
    }};
    try {{
      const parsed = new URL(raw, location.href);
      for (const paramValue of parsed.searchParams.values()) {{
        const decoded = (() => {{
          try {{ return decodeURIComponent(paramValue); }} catch (_) {{ return String(paramValue || ''); }}
        }})();
        if (!looksLikeNestedUrl(decoded)) continue;
        const nested = absoluteUrl(decoded);
        if (nested && nested !== parsed.href) candidates.push(nested);
      }}
    }} catch (_) {{}}
    const decodedRaw = (() => {{
      try {{ return decodeURIComponent(raw); }} catch (_) {{ return raw; }}
    }})();
    for (const match of decodedRaw.matchAll(/https?:\\/\\//ig)) {{
      const start = Number(match.index || 0);
      if (start <= 0) continue;
      const nested = absoluteUrl(decodedRaw.slice(start));
      if (nested) candidates.push(nested);
    }}
    const matches = decodedRaw.match(/https?:\\/\\/[^\\s"'<>]+/g) || [];
    for (const match of matches.slice(1)) {{
      const nested = absoluteUrl(match);
      if (nested) candidates.push(nested);
    }}
    return candidates.filter(Boolean).pop() || '';
  }};
  const resolvedItemUrl = (value) => nestedHttpUrl(value) || absoluteUrl(value);
	  const tokenSet = (value) => new Set((String(value || '').toLowerCase().match(/[\\p{{L}}\\p{{N}}]{{3,}}/gu) || []).slice(0, 50));
	  const searchQueryTokens = (() => {{
	    try {{
	      const params = new URL(location.href).searchParams;
	      const values = [];
	      for (const name of ['q', 'k', 'query', 'search']) {{
	        for (const value of params.getAll(name)) {{
	          if (value) values.push(value);
	        }}
	      }}
	      return Array.from(tokenSet(values.join(' '))).slice(0, 8);
	    }} catch (_) {{
	      return [];
	    }}
	  }})();
	  const matchesSearchQuery = (value) => {{
	    if (!searchQueryTokens.length) return true;
	    const haystack = String(value || '').toLowerCase();
	    return searchQueryTokens.some((token) => haystack.includes(token));
	  }};
	  const stableTextKey = (value) => (String(value || '').toLowerCase().match(/[\\p{{L}}\\p{{N}}]+/gu) || [])
	    .slice(0, 32)
	    .join(' ');
  const tokenOverlap = (left, right) => {{
    const leftTokens = tokenSet(left);
    const rightTokens = tokenSet(right);
    if (!leftTokens.size || !rightTokens.size) return 0;
    let overlap = 0;
    for (const token of leftTokens) {{
      if (rightTokens.has(token)) overlap += 1;
    }}
    return overlap / Math.max(1, Math.min(leftTokens.size, rightTokens.size));
  }};
  const firstSrcsetUrl = (value) => {{
    const first = String(value || '').split(',').map((part) => part.trim().split(/\\s+/)[0]).find(Boolean);
    return absoluteUrl(first);
  }};
  const imageUrlFor = (img) => {{
    if (!img) return '';
    const candidates = [
      img.currentSrc,
      img.src,
      img.getAttribute('src'),
      img.getAttribute('data-src'),
      img.getAttribute('data-original'),
      img.getAttribute('data-lazy-src'),
      img.getAttribute('data-image'),
      img.getAttribute('data-image-src'),
      firstSrcsetUrl(img.getAttribute('srcset') || img.getAttribute('data-srcset')),
    ];
    return candidates.map(absoluteUrl).find(Boolean) || '';
  }};
  const usefulImage = (root) => {{
    for (const img of Array.from(root.querySelectorAll('img, source'))) {{
      const url = imageUrlFor(img);
      if (!url) continue;
      const rect = img.getBoundingClientRect();
      const naturalWidth = Number(img.naturalWidth || img.width || rect.width || 0);
      const naturalHeight = Number(img.naturalHeight || img.height || rect.height || 0);
      if ((visible(img) || naturalWidth >= 80 || naturalHeight >= 80) && naturalWidth >= 48 && naturalHeight >= 48) {{
        return {{
          url,
          alt: textOf(img.getAttribute('alt') || img.getAttribute('title') || '', 140),
          width: Math.round(naturalWidth || rect.width || 0),
          height: Math.round(naturalHeight || rect.height || 0),
        }};
      }}
    }}
    return {{url: '', alt: '', width: 0, height: 0}};
  }};
  const itemTextLimit = 1400;
  const bestRootFor = (anchor) => {{
    const semantic = anchor.closest('article, li, [role="listitem"], [role="article"], [itemtype], [itemscope]');
    if (semantic && visible(semantic)) {{
      const semanticText = String(semantic.innerText || semantic.textContent || '');
      const semanticLinks = semantic.querySelectorAll ? semantic.querySelectorAll('a[href]').length : 0;
      if (semanticText.length <= itemTextLimit && semanticLinks <= 12) return semantic;
    }}
    let best = anchor;
    let node = anchor;
    for (let depth = 0; depth < 6 && node && node !== document.body; depth += 1, node = node.parentElement) {{
      const rect = node.getBoundingClientRect();
      const linkCount = node.querySelectorAll ? node.querySelectorAll('a[href]').length : 0;
      const imageCount = node.querySelectorAll ? node.querySelectorAll('img, source').length : 0;
      const rawText = String(node.innerText || node.textContent || '');
      const text = textOf(rawText, 600);
      if (
        visible(node) && rect.width >= 80 && rect.height >= 40 &&
        rawText.length <= itemTextLimit && text.length >= 12 &&
        (imageCount || linkCount <= 8)
      ) {{
        best = node;
        if (imageCount && text.length >= 20) break;
      }}
    }}
    return best;
  }};
  // Retain the enclosing section's label; item-local text cannot establish
  // membership in a labeled collection. This is DOM structure, not vendor text.
  const sectionNodes = new Map();
  const headingCache = new WeakMap();
  const sectionFor = (anchor, itemRoot) => {{
    for (let node = itemRoot.parentElement, depth = 0; node && depth < 10;
         node = node.parentElement, depth += 1) {{
      if (!headingCache.has(node)) headingCache.set(node,
        Array.from(node.querySelectorAll('h1,h2,h3,h4,h5,h6,[role="heading"]')).reverse());
      const heading = headingCache.get(node).find((h) =>
        visible(h) && !itemRoot.contains(h) &&
        !h.closest('article,li,[role="listitem"],[role="article"]') &&
        Boolean(h.compareDocumentPosition(anchor) & Node.DOCUMENT_POSITION_FOLLOWING));
      if (heading) {{
        if (!sectionNodes.has(heading)) sectionNodes.set(heading, {{
          id: 'section-' + sectionNodes.size,
          heading: textOf(heading.innerText || heading.textContent, 160),
        }});
        return sectionNodes.get(heading);
      }}
      if (node === document.body) break;
    }}
    return null;
  }};
  const titleFrom = (anchor, root, image) => {{
    // A card can wrap credits, the headline and a teaser in the same link.
    // Prefer a single visible heading owned by that link, never a sibling.
    const headings = Array.from(anchor.querySelectorAll(
      'h1,h2,h3,h4,h5,h6,[role="heading"],[itemprop~="headline"]'
    )).filter(node => node.closest('a[href]') === anchor && visible(node));
    const shared = root !== anchor && Array.from(root.querySelectorAll('a[href]'))
      .some(link => link.href !== anchor.href);
    const candidates = [
      headings.length === 1 ? headings[0].innerText : '',
      anchor.getAttribute('aria-label'),
      anchor.getAttribute('title'),
      ...(headings.length > 1 ? [] : [
        anchor.innerText,
        anchor.textContent,
        shared ? anchor.querySelector('img[alt]')?.alt : image.alt,
        shared ? '' : root.querySelector('h1,h2,h3,h4,[role="heading"]')?.innerText,
        shared ? '' : root.innerText,
      ]),
    ];
    for (const value of candidates) {{
      const text = textOf(value, 160);
      if (text.length >= 3) return text;
    }}
    return '';
  }};
  // Offer selectors witnessed in the rendered DOM, without guessing site
  // regions or assigning editorial meaning from class names or prose. The
  // agent still selects and tests the relevant scope before saving a probe.
  const availableScopes = () => {{
    const groups = new Map();
    const add = (selector, anchor, label) => {{
      const target = absoluteUrl(anchor.getAttribute('href'));
      if (!selector || !label || !target) return;
      if (!groups.has(selector)) groups.set(selector, {{selector, urls: new Set(), sample_text: []}});
      const group = groups.get(selector);
      group.urls.add(target);
      if (group.sample_text.length < 2 && !group.sample_text.includes(label)) group.sample_text.push(label);
    }};
    for (const anchor of Array.from(document.querySelectorAll('a[href]')).slice(0, 800)) {{
      if (!visible(anchor) || anchor.closest('nav,header,footer,[role="navigation"]')) continue;
      const nodes = [anchor, ...Array.from(anchor.querySelectorAll('h1,h2,h3,h4,h5,h6,span,strong,[role="heading"]')).slice(0, 12)];
      for (const node of nodes) {{
        const directText = textOf(Array.from(node.childNodes).filter((n) => n.nodeType === Node.TEXT_NODE)
          .map((n) => n.textContent).join(' '), 100);
        if (directText.length < 3 || !visible(node)) continue;
        const classes = Array.from(node.classList).slice(0, 2);
        const marker = node.tagName.toLowerCase() + classes.map((name) => '.' + CSS.escape(name)).join('');
        if (!classes.length && !node.matches('h1,h2,h3,h4,h5,h6,[role="heading"]')) continue;
        add(node === anchor ? marker : 'a:has(' + marker + ')', anchor, directText);
      }}
    }}
    return Array.from(groups.values()).sort((a, b) => b.urls.size - a.urls.size)
      .slice(0, 12).map((group) => ({{selector: group.selector,
        visible_link_count: group.urls.size, sample_text: group.sample_text}}));
  }};
  const numericSnippets = (text) => {{
    const snippets = [];
    for (const line of String(text || '').split(/\\n+/)) {{
      const compact = textOf(line, 90);
      if (!compact || compact.length < 2) continue;
      if (/[\\p{{Sc}}]|\\b[A-Z]{{3}}\\b|\\d/u.test(compact)) snippets.push(compact);
      if (snippets.length >= 3) break;
    }}
    return snippets;
  }};
  const priceSnippets = (text) => {{
    const snippets = [];
    const source = String(text || '');
    const pattern = /(?:[\\p{{Sc}}]\\s*\\d[\\d,]*(?:\\.\\d{{2}})?|\\d[\\d,]*(?:\\.\\d{{2}})?\\s*(?:USD|CAD|EUR|GBP|AUD|NZD|JPY|CNY|INR))/giu;
    for (const match of source.matchAll(pattern)) {{
      const compact = textOf(match[0], 40);
      if (!compact || snippets.includes(compact)) continue;
      snippets.push(compact);
      if (snippets.length >= 3) break;
    }}
    return snippets;
  }};
  const roots = [];
  if (rootSelector) {{
    for (const root of Array.from(document.querySelectorAll(rootSelector))) {{
      if (visible(root)) roots.push(root);
    }}
  }}
  let namedAnchors = null;
  let matchedHeadings = 0;
  if (wantedHeading) {{
    const normalizeHeading = (value) => textOf(value, 200).normalize('NFKC').toLocaleLowerCase();
    const searchRoots = rootSelector ? roots.slice() : [document.body];
    namedAnchors = [];
    for (const searchRoot of searchRoots) {{
      const headings = Array.from(searchRoot.querySelectorAll('h1,h2,h3,h4,h5,h6,[role="heading"]'))
        .filter((heading) => visible(heading) && !heading.closest('article,li,[role="listitem"],[role="article"]'));
      const level = (heading) => Number(heading.getAttribute('aria-level') || heading.tagName.slice(1)) || 6;
      for (let index = 0; index < headings.length; index += 1) {{
        const heading = headings[index];
        if (normalizeHeading(heading.innerText || heading.textContent) !== normalizeHeading(wantedHeading)) continue;
        matchedHeadings += 1;
        if (!sectionNodes.has(heading)) sectionNodes.set(heading, {{
          id: 'section-' + sectionNodes.size,
          heading: textOf(heading.innerText || heading.textContent, 160),
        }});
        // A logical section ends at the next peer or higher heading. Choosing
        // an outer <section> can accidentally read the entire page; empty
        // regions must not borrow the following region's links either.
        const boundary = headings.slice(index + 1).find((next) => level(next) <= level(heading));
        for (const anchor of searchRoot.querySelectorAll('a[href]')) {{
          if (!heading.contains(anchor) &&
              Boolean(heading.compareDocumentPosition(anchor) & Node.DOCUMENT_POSITION_FOLLOWING) &&
              (!boundary || Boolean(anchor.compareDocumentPosition(boundary) & Node.DOCUMENT_POSITION_FOLLOWING))) {{
            namedAnchors.push(anchor);
          }}
        }}
      }}
    }}
  }}
  if ((rootSelector && !roots.length) || (wantedHeading && !matchedHeadings)) return {{
    url: location.href, title: document.title, items: [],
    coverage: {{scope_found: false, selector: rootSelector || null,
      section_heading: wantedHeading || null, truncated: false, sections: [], available_scopes: availableScopes()}},
  }};
  const anchors = namedAnchors !== null ? namedAnchors : roots.length
    ? roots.flatMap((root) => [
        ...(root.matches('a[href]') ? [root] : []),
        ...Array.from(root.querySelectorAll('a[href]')),
      ])
    : Array.from(document.querySelectorAll('a[href]'));
  const candidates = [];
  let sourceIndex = 0;
  for (const anchor of anchors) {{
    if (!visible(anchor) && !Array.from(anchor.querySelectorAll('img')).some(visible)) continue;
    const url = absoluteUrl(anchor.getAttribute('href') || anchor.href);
    if (!url) continue;
    const root = bestRootFor(anchor);
    const image = usefulImage(root);
    const rawRootText = root.innerText || root.textContent || anchor.innerText || anchor.textContent || '';
    const rankingPreview = textOf(rawRootText, 180);
    const snippets = numericSnippets(rawRootText);
    const prices = priceSnippets(rawRootText);
	    const title = titleFrom(anchor, root, image);
	    const resolvedUrl = resolvedItemUrl(url);
	    const depth = pathDepth(resolvedUrl || url);
	    const titleImageOverlap = tokenOverlap(title, image.alt);
	    const anchorTitleOverlap = tokenOverlap(anchor.innerText || anchor.textContent || '', title);
	    if (!title && !image.url && rankingPreview.length < 12) continue;
	    if (!matchesSearchQuery([title, image.alt, rankingPreview, anchor.innerText || anchor.textContent || ''].join(' '))) continue;
	    if (!image.url && !snippets.length && depth < 2) continue;
    sourceIndex += 1;
    const score =
      (image.url ? 40 : 0) +
      (snippets.length ? 14 : 0) +
      Math.min(depth, 4) * 4 +
      (title.length >= 8 ? 6 : 0) +
      (titleImageOverlap >= 0.5 ? 18 : titleImageOverlap >= 0.25 ? 8 : 0) +
      (anchorTitleOverlap >= 0.5 ? 6 : 0) +
      (rankingPreview.length >= 30 ? 4 : 0) -
      (depth < 2 ? 12 : 0) -
      (image.url && titleImageOverlap < 0.15 && anchorTitleOverlap < 0.15 ? 14 : 0);
    const section = sectionFor(anchor, root);
    // The optional headline selector needs the rendered label from the same
    // anchor and its literal href. General item heuristics may borrow a
    // parent title or resolve a destination embedded in a tracking URL.
    const listingText = listingCandidates && visible(anchor) && anchor.href === (resolvedUrl || url)
      && anchor.closest('main,[role="main"],article,[role="article"]')
      && !anchor.hasAttribute('download')
      && !anchor.closest('nav,aside,footer,[role="navigation"],[role="dialog"],[hidden],[inert],[aria-hidden="true" i]')
        ? (anchor.innerText || '').trim().slice(0, 500) : '';
    candidates.push({{
      ...(listingText ? {{listing_text: listingText}} : {{}}),
      score,
      title_quality: (anchor.matches('h1,h2,h3,h4,h5,h6,[role="heading"]') ||
        anchor.closest('h1,h2,h3,h4,h5,h6,[role="heading"]') ||
        anchor.querySelector('h1,h2,h3,h4,h5,h6,[role="heading"]')) ? 4 :
        (!anchor.querySelector('img,source') && textOf(anchor.innerText || anchor.textContent).length >= 3 ? 3 : 1),
      section_id: section ? section.id : null,
      section_heading: section ? section.heading : '',
      source_index: sourceIndex,
      url: resolvedUrl || url,
      canonical_url: resolvedUrl || url,
      url_path_depth: depth,
      title,
      link_text: textOf(anchor.innerText || anchor.textContent || '', 140),
      image_url: image.url,
      image_alt: image.alt,
      image_width: image.width,
      image_height: image.height,
      price_text: prices[0] || '',
      price_candidates: prices,
      // Preserve the bounded card for evidence. Only ranking uses the short preview.
      compact_text: textOf(rawRootText, itemTextLimit),
      ...capturedTimes(root, visible, {{anchor}}),
      numeric_snippets: snippets,
    }});
  }}
  candidates.sort((left, right) => right.score - left.score || left.source_index - right.source_index);
  const unique = [];
  const seenUrls = new Map();
  for (const item of candidates) {{
    const urlKey = item.canonical_url || item.url;
    if (seenUrls.has(urlKey)) {{
      const previous = seenUrls.get(urlKey);
      // Image links and title links often point to the same record. Preserve
      // the image-rich row, but take its title from the stronger text/heading
      // companion instead of keeping a photo credit or decorative alt label.
      if (item.listing_text && (!previous.listing_text || item.title_quality > previous.title_quality)) {{
        previous.listing_text = item.listing_text;
      }}
      if (item.title_quality > previous.title_quality && item.title) {{
        previous.title = item.title;
        previous.link_text = item.link_text;
        previous.title_quality = item.title_quality;
        // A shared destination does not imply the same record or showing.
        if (item.timestamps) previous.timestamps = item.timestamps;
        else delete previous.timestamps;
      }}
      if (item.section_id && previous.section_id !== item.section_id &&
          !(previous.additional_sections || []).some((section) => section.id === item.section_id)) {{
        if (!previous.additional_sections) previous.additional_sections = [];
        previous.additional_sections.push({{id: item.section_id, heading: item.section_heading}});
      }}
      continue;
    }}
    seenUrls.set(urlKey, item);
    unique.push(item);
  }}
  const selected = unique.slice(0, maxItems);
  const sections = Array.from(sectionNodes.values()).map((section) => {{
    const belongs = (item) => item.section_id === section.id ||
      (item.additional_sections || []).some((extra) => extra.id === section.id);
    const total = unique.filter(belongs).length;
    const returned = selected.filter(belongs).length;
    return {{...section, total_items: total, returned_items: returned, complete: total === returned}};
  }});
  const items = selected.map((item, index) => {{
    const {{score, title_quality, ...rest}} = item;
    return {{...rest, source_index: index + 1}};
  }});
  return {{
	    url: location.href,
	    title: document.title,
	    query_tokens: searchQueryTokens,
        coverage: {{scope_found: true, selector: rootSelector || null,
          section_heading: wantedHeading || null,
          candidate_count: unique.length, returned_count: items.length,
          truncated: unique.length > items.length, sections,
          ...(unique.length > items.length ? {{available_scopes: availableScopes()}} : {{}})}},
	    item_count: items.length,
	    items,
  }};
}})()
"""


_BROWSER_DOM_DETAIL_SCHEMA_VERSION = 1
_BROWSER_DOM_DETAIL_KIND = "browser_dom_detail"
_BROWSER_DOM_DETAIL_ORIGIN = "runtime_owned_dom_extractor"


def _browser_extract_detail_script(*, selector: str | None = None, expected_heading: str | None = None,
                                   match_document_title: bool = False) -> str:
    """Build the fixed, runtime-owned current-page detail extractor.

    The model may choose a CSS scope, but it cannot provide or alter the
    extraction program. This keeps authoritative record fields separate from
    arbitrary ``browser_run_js`` return values.
    """

    from .crawl4ai_records import CAPTURE_TIMES

    return f"""
(() => {{
  {CAPTURE_TIMES}
  const rootSelector = {json.dumps(selector or "")};
  const expectedHeading = {json.dumps(expected_heading or "")};
  const matchDocumentTitle = {json.dumps(match_document_title)};
  const compact = (value, limit = 1200) => String(value || '')
    .replace(/\\s+/g, ' ')
    .trim()
    .slice(0, limit);
  const paintAlphaIsZero = (value) => {{
    const normalized = String(value || '').trim().toLocaleLowerCase();
    if (!normalized || normalized === 'none') return false;
    if (normalized === 'transparent') return true;
    if (/(?:rgba|hsla)\\([^)]*[,/]\\s*(?:0(?:\\.0*)?|\\.0+)\\s*\\)$/u.test(normalized)) {{
      return true;
    }}
    return /\\/\\s*(?:0(?:\\.0*)?|\\.0+)(?:%\\s*)?\\)$/u.test(normalized);
  }};
  const paintValueIsFullyTransparent = (value) => {{
    const normalized = String(value || '').trim().toLocaleLowerCase();
    if (!normalized || normalized === 'none' || normalized === 'transparent') return true;
    const colors = normalized.match(/(?:rgba|hsla|color|oklch|oklab|lab|lch)\\([^)]*\\)/gu) || [];
    return Boolean(colors.length && colors.every(paintAlphaIsZero));
  }};
  const paintCssLayers = (value) => {{
    const layers = [];
    let depth = 0;
    let current = '';
    for (const character of String(value || '')) {{
      if (character === '(') depth += 1;
      if (character === ')') depth = Math.max(0, depth - 1);
      if (character === ',' && depth === 0) {{
        layers.push(current.trim());
        current = '';
        continue;
      }}
      current += character;
    }}
    if (current.trim() || !layers.length) layers.push(current.trim());
    return layers.filter(Boolean);
  }};
  const paintCssTokens = (value) => {{
    const tokens = [];
    let depth = 0;
    let current = '';
    for (const character of String(value || '').trim()) {{
      if (/\\s/u.test(character) && depth === 0) {{
        if (current) tokens.push(current);
        current = '';
        continue;
      }}
      current += character;
      if (character === '(') depth += 1;
      if (character === ')') depth = Math.max(0, depth - 1);
    }}
    if (current) tokens.push(current);
    return tokens;
  }};
  const paintNumericCssValue = (token, basis, {{autoValue = basis}} = {{}}) => {{
    const normalized = String(token || '').trim().toLocaleLowerCase();
    if (normalized === 'auto') return autoValue;
    const calcMatch = normalized.match(
      /^calc\\(\\s*([+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+))%\\s*([+-])\\s*([0-9]+(?:\\.[0-9]*)?|\\.[0-9]+)px\\s*\\)$/u
    );
    if (calcMatch) {{
      return (
        basis * Number(calcMatch[1]) / 100
        + Number(calcMatch[3]) * (calcMatch[2] === '-' ? -1 : 1)
      );
    }}
    const match = normalized.match(
      /^([+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+))(px|%)?$/u
    );
    if (!match) return Number.NaN;
    const amount = Number(match[1]);
    if (!match[2] && amount !== 0) return Number.NaN;
    return match[2] === '%' ? basis * amount / 100 : amount;
  }};
  const paintImageSize = (value, rect) => {{
    const tokens = paintCssTokens(value || 'auto');
    if (!tokens.length) return null;
    if (tokens.length === 1 && /^(?:cover|contain)$/u.test(tokens[0])) {{
      return [rect.width, rect.height];
    }}
    const width = paintNumericCssValue(tokens[0], rect.width);
    const height = paintNumericCssValue(tokens[1] || 'auto', rect.height);
    if (![width, height].every(Number.isFinite)) return null;
    return [width, height];
  }};
  const paintPositionComponent = (token) => {{
    const normalized = String(token || '').trim().toLocaleLowerCase();
    if (normalized === 'center') return {{percent: 0.5, pixels: 0}};
    if (normalized === 'left' || normalized === 'top') return {{percent: 0, pixels: 0}};
    if (normalized === 'right' || normalized === 'bottom') return {{percent: 1, pixels: 0}};
    const calcMatch = normalized.match(
      /^calc\\(\\s*([+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+))%\\s*([+-])\\s*([0-9]+(?:\\.[0-9]*)?|\\.[0-9]+)px\\s*\\)$/u
    );
    if (calcMatch) {{
      return {{
        percent: Number(calcMatch[1]) / 100,
        pixels: Number(calcMatch[3]) * (calcMatch[2] === '-' ? -1 : 1),
      }};
    }}
    const match = normalized.match(
      /^([+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+))(px|%)?$/u
    );
    if (!match) return null;
    const amount = Number(match[1]);
    if (!match[2] && amount !== 0) return null;
    return match[2] === '%'
      ? {{percent: amount / 100, pixels: 0}}
      : {{percent: 0, pixels: amount}};
  }};
  const paintEdgePositionComponent = (edge, distance) => {{
    const anchor = paintPositionComponent(edge);
    const offset = paintNumericCssValue(distance, 0, {{autoValue: Number.NaN}});
    if (!anchor || !Number.isFinite(offset)) return null;
    const reverse = edge === 'right' || edge === 'bottom';
    return {{percent: anchor.percent, pixels: reverse ? -offset : offset}};
  }};
  const paintBackgroundPosition = (value) => {{
    const tokens = paintCssTokens(value || '0% 0%');
    if (
      tokens.length >= 4
      && /^(?:left|right)$/u.test(tokens[0])
      && /^(?:top|bottom)$/u.test(tokens[2])
    ) {{
      return [
        paintEdgePositionComponent(tokens[0], tokens[1]),
        paintEdgePositionComponent(tokens[2], tokens[3]),
      ];
    }}
    if (tokens.length === 1) {{
      if (/^(?:top|bottom)$/u.test(tokens[0])) {{
        return [paintPositionComponent('center'), paintPositionComponent(tokens[0])];
      }}
      return [paintPositionComponent(tokens[0]), paintPositionComponent('center')];
    }}
    return [
      paintPositionComponent(tokens[0] || '0%'),
      paintPositionComponent(tokens[1] || '0%'),
    ];
  }};
  const paintRepeatedAxes = (value) => {{
    const tokens = paintCssTokens(value || 'repeat').map((token) => token.toLocaleLowerCase());
    if (tokens[0] === 'repeat-x') return [true, false];
    if (tokens[0] === 'repeat-y') return [false, true];
    const repeats = (token) => token !== 'no-repeat';
    return [repeats(tokens[0] || 'repeat'), repeats(tokens[1] || tokens[0] || 'repeat')];
  }};
  const paintLayerGeometryCanPaint = (size, position, repeat, rect) => {{
    const container = [rect.width, rect.height];
    const imageSize = paintImageSize(size, rect);
    const offsets = paintBackgroundPosition(position);
    const repeats = paintRepeatedAxes(repeat);
    if (
      !imageSize
      || offsets.some((offset) => !offset)
      || container.some((dimension) => !(dimension > 0))
    ) return false;
    return imageSize.every((dimension, axis) => {{
      if (!(dimension > 0)) return false;
      if (repeats[axis]) return true;
      const offset = (
        (container[axis] - dimension) * offsets[axis].percent
        + offsets[axis].pixels
      );
      return offset < container[axis] && offset + dimension > 0;
    }});
  }};
  const filterSuppressesPaint = (value) => Array.from(
    String(value || '').matchAll(/opacity\\(\\s*([0-9.]+)\\s*(%)?\\s*\\)/giu)
  ).some((match) => Number(match[1]) <= 0);
  const maskSuppressesPaint = (image, size, position, repeat, rect) => {{
    const imageLayers = paintCssLayers(image);
    if (!imageLayers.length || imageLayers.every((layer) => layer === 'none')) return false;
    const sizeLayers = paintCssLayers(size || 'auto');
    const positionLayers = paintCssLayers(position || '0% 0%');
    const repeatLayers = paintCssLayers(repeat || 'repeat');
    const layerValue = (layers, index, fallback) => (
      layers.length ? layers[index % layers.length] : fallback
    );
    return imageLayers.every((layer, index) => (
      layer === 'none'
      || paintValueIsFullyTransparent(layer)
      || !paintLayerGeometryCanPaint(
        layerValue(sizeLayers, index, 'auto'),
        layerValue(positionLayers, index, '0% 0%'),
        layerValue(repeatLayers, index, 'repeat'),
        rect,
      )
    ));
  }};
  const cssInsetValue = (token, basis) => {{
    const match = String(token || '').match(/^(-?[0-9.]+)(%|px)?$/u);
    if (!match) return Number.NaN;
    return match[2] === '%' ? Number(match[1]) * basis / 100 : Number(match[1]);
  }};
  const clipPathSuppressesPaint = (value, rect) => {{
    const normalized = String(value || '').trim();
    const inset = normalized.match(/^inset\\(([^)]*)\\)/iu);
    if (inset) {{
      const tokens = inset[1].trim().split(/\\s+/u).filter(Boolean);
      if (!tokens.length || tokens.some((token) => token.includes('round'))) return false;
      const sides = tokens.length === 1
        ? [tokens[0], tokens[0], tokens[0], tokens[0]]
        : tokens.length === 2
          ? [tokens[0], tokens[1], tokens[0], tokens[1]]
          : tokens.length === 3
            ? [tokens[0], tokens[1], tokens[2], tokens[1]]
            : tokens.slice(0, 4);
      const top = cssInsetValue(sides[0], rect.height);
      const right = cssInsetValue(sides[1], rect.width);
      const bottom = cssInsetValue(sides[2], rect.height);
      const left = cssInsetValue(sides[3], rect.width);
      return [top, right, bottom, left].every(Number.isFinite)
        && (top + bottom >= rect.height || left + right >= rect.width);
    }}
    const radial = normalized.match(/^(?:circle|ellipse)\\(\\s*([^\\s,)]+)/iu);
    if (radial) {{
      const radius = cssInsetValue(radial[1], Math.min(rect.width, rect.height));
      if (Number.isFinite(radius) && radius <= 0) return true;
    }}
    const polygon = normalized.match(/^polygon\\((.*)\\)$/iu);
    if (polygon) {{
      const points = polygon[1].split(',').map((point) => {{
        const coordinates = point.trim().split(/\\s+/u);
        return [
          cssInsetValue(coordinates[0], rect.width),
          cssInsetValue(coordinates[1], rect.height),
        ];
      }}).filter((point) => point.every(Number.isFinite));
      if (points.length >= 3) {{
        const twiceArea = Math.abs(points.reduce((area, point, index) => {{
          const next = points[(index + 1) % points.length];
          return area + point[0] * next[1] - next[0] * point[1];
        }}, 0));
        if (twiceArea <= 1e-7) return true;
      }}
    }}
    const path = normalized.match(
      /^path\\(\\s*(?:(?:evenodd|nonzero)\\s*,\\s*)?["']([^"']*)["']\\s*\\)$/iu
    );
    if (path) {{
      const commands = path[1].match(/[a-z]/giu) || [];
      if (
        !commands.length
        || commands.every((command) => command.toLocaleLowerCase() === 'm')
      ) return true;
    }}
    return false;
  }};
  const legacyClipSuppressesPaint = (value) => {{
    const normalized = String(value || '').trim();
    if (!normalized || normalized === 'auto') return false;
    const numbers = normalized.match(/-?[0-9.]+/g) || [];
    if (numbers.length < 4) return false;
    const [top, right, bottom, left] = numbers.slice(0, 4).map(Number);
    return bottom <= top || right <= left;
  }};
  const transformSuppressesPaint = (value) => {{
    const normalized = String(value || '').trim();
    if (!normalized || normalized === 'none') return false;
    try {{
      const matrix = new DOMMatrixReadOnly(normalized);
      return Math.hypot(matrix.m11, matrix.m12, matrix.m13) <= 1e-7
        || Math.hypot(matrix.m21, matrix.m22, matrix.m23) <= 1e-7;
    }} catch (_error) {{
      return false;
    }}
  }};
  const styleSuppressesPaint = (element, style) => {{
    const rect = element.getBoundingClientRect();
    return filterSuppressesPaint(style.filter)
      || maskSuppressesPaint(
        style.maskImage,
        style.maskSize,
        style.maskPosition,
        style.maskRepeat,
        rect,
      )
      || maskSuppressesPaint(
        style.webkitMaskImage,
        style.webkitMaskSize,
        style.webkitMaskPosition,
        style.webkitMaskRepeat,
        rect,
      )
      || transformSuppressesPaint(style.transform)
      || clipPathSuppressesPaint(style.clipPath, rect)
      || legacyClipSuppressesPaint(style.clip);
  }};
  const paintVisible = (element) => {{
    if (!element) return false;
    const elementRect = element.getBoundingClientRect();
    let clippedLeft = elementRect.left;
    let clippedRight = elementRect.right;
    let clippedTop = elementRect.top;
    let clippedBottom = elementRect.bottom;
    let current = element;
    while (current && current.nodeType === Node.ELEMENT_NODE) {{
      const currentStyle = window.getComputedStyle(current);
      if (
        currentStyle.visibility === 'hidden'
        || currentStyle.display === 'none'
        || currentStyle.contentVisibility === 'hidden'
        || Number.parseFloat(currentStyle.opacity) === 0
        || styleSuppressesPaint(current, currentStyle)
      ) return false;
      const currentRect = current.getBoundingClientRect();
      if (
        currentStyle.position === 'fixed'
        && (
          currentRect.right <= 0
          || currentRect.left >= window.innerWidth
          || currentRect.bottom <= 0
          || currentRect.top >= window.innerHeight
        )
      ) return false;
      const clipsX = /^(?:hidden|clip)$/u.test(currentStyle.overflowX);
      const clipsY = /^(?:hidden|clip)$/u.test(currentStyle.overflowY);
      if (clipsX) {{
        clippedLeft = Math.max(clippedLeft, currentRect.left);
        clippedRight = Math.min(clippedRight, currentRect.right);
      }}
      if (clipsY) {{
        clippedTop = Math.max(clippedTop, currentRect.top);
        clippedBottom = Math.min(clippedBottom, currentRect.bottom);
      }}
      if (clippedRight <= clippedLeft || clippedBottom <= clippedTop) return false;
      if (
        (clipsX || clipsY)
        && currentRect.width <= 1
        && currentRect.height <= 1
      ) return false;
      if (
        typeof current.checkVisibility === 'function'
        && !current.checkVisibility({{
          checkOpacity: true,
          checkVisibilityCSS: true,
          contentVisibilityAuto: true,
        }})
      ) return false;
      current = current.parentElement;
    }}
    const rect = elementRect;
    return rect.width > 0
      && rect.height > 0
      && rect.right + window.scrollX > 0
      && rect.bottom + window.scrollY > 0;
  }};
  const visible = (element) => {{
    let current = element;
    while (current && current.nodeType === Node.ELEMENT_NODE) {{
      if (current.getAttribute('aria-hidden') === 'true') return false;
      current = current.parentElement;
    }}
    return paintVisible(element);
  }};
  const initialRoot = rootSelector
    ? document.querySelector(rootSelector)
    : (document.querySelector('main, [role="main"]') || document.body);
  if (!initialRoot) {{
    return {{
      ok: false,
      reason: 'scope_not_found',
      selector: rootSelector || null,
      page: {{url: location.href, title: document.title}},
    }};
  }}
  const headingSelectors = '[itemprop="name"], h1, [role="heading"][aria-level="1"]';
  const priceSelectors = '[itemprop~="price"], [data-price], [class*="price" i], [id*="price" i]';
  const visibleHeadings = Array.from(initialRoot.querySelectorAll(
    'h1, [role="heading"][aria-level="1"]'
  )).filter(visible);
  const headingTokens = (value) => compact(value, 800).normalize('NFKC').toLowerCase()
    .match(/[\\p{{L}}\\p{{M}}\\p{{N}}]+/gu)?.join(' ') || '';
  let normalizedHeading = headingTokens(expectedHeading);
  if (!expectedHeading && matchDocumentTitle && visibleHeadings.length > 1) {{
    const pageTitle = ` ${{headingTokens(document.title)}} `;
    const headingMatches = visibleHeadings.map((heading) => headingTokens(heading.innerText))
      .filter((heading) => heading.length >= 24 && pageTitle.includes(` ${{heading}} `));
    if (headingMatches.length === 1) normalizedHeading = headingMatches[0];
  }}
  const primaryHeadings = normalizedHeading ? visibleHeadings.filter((element) => {{
    return ` ${{headingTokens(element.innerText)}} `.includes(` ${{normalizedHeading}} `);
  }}) : visibleHeadings;
  if (expectedHeading && (!normalizedHeading || !primaryHeadings.length)) {{
    return {{ok: false, reason: 'expected_detail_heading_missing'}};
  }}
  if (primaryHeadings.length > 1) {{
    return {{
      ok: false,
      reason: 'ambiguous_detail_scope',
      selector: rootSelector || null,
      candidate_count: primaryHeadings.length,
      page: {{url: location.href, title: document.title}},
    }};
  }}
  const candidateRoots = Array.from(initialRoot.querySelectorAll(
    'article, [role="article"], [role="listitem"], [itemscope]'
  )).filter((element) => {{
    if (!visible(element)) return false;
    const heading = element.querySelector(headingSelectors);
    const link = element.querySelector('a[href]');
    const price = element.querySelector(priceSelectors);
    return Boolean(heading && (link || price));
  }});
  const titleElement = primaryHeadings[0]
    || Array.from(initialRoot.querySelectorAll('[itemprop="name"]')).find(visible)
    || null;
  if (!titleElement) {{
    const visibleRecordLinks = Array.from(initialRoot.querySelectorAll('a[href]'))
      .filter((element) => visible(element) && compact(element.textContent, 300));
    return {{
      ok: false,
      reason: visibleRecordLinks.length > 1
        ? 'ambiguous_detail_scope'
        : 'missing_primary_detail_title',
      selector: rootSelector || null,
      candidate_count: visibleRecordLinks.length,
      page: {{url: location.href, title: document.title}},
    }};
  }}
  const containingCandidate = titleElement
    ? candidateRoots.find((candidate) => candidate.contains(titleElement))
    : null;
  let primaryContainer = null;
  if (primaryHeadings.length === 1 && titleElement) {{
    const detailEvidenceSelectors = `${{priceSelectors}}, [itemprop="description"], [itemprop="availability"], [class*="availability" i], [id*="availability" i]`;
    const hasSubstantiveDetailEvidence = (candidate) =>
      Array.from(candidate.querySelectorAll(detailEvidenceSelectors)).some((element) => {{
        const value = compact(
          element.getAttribute('content')
          || element.getAttribute('value')
          || element.getAttribute('data-price')
          || element.getAttribute('aria-label')
          || element.getAttribute('href')
          || element.textContent,
          600,
        );
        return Boolean(value && (element.matches('meta, link') || visible(element)));
      }});
    let candidate = titleElement.parentElement;
    while (candidate && initialRoot.contains(candidate)) {{
      if (candidate !== initialRoot && hasSubstantiveDetailEvidence(candidate)) {{
        primaryContainer = candidate;
        break;
      }}
      if (candidate === initialRoot) break;
      candidate = candidate.parentElement;
    }}
  }}
  const root = containingCandidate || primaryContainer || initialRoot;
  const isCompetingHeading = (heading) => {{
    if (heading === titleElement || !root.contains(heading)) return false;
    if (heading.matches('a[href]') || heading.closest('a[href]') || heading.querySelector('a[href]')) return true;
    // A same-level section title is common on detail pages. Treat it as a
    // separate record only if its own branch has independent price evidence.
    let branch = heading.parentElement;
    while (branch && root.contains(branch) && !branch.contains(titleElement)) {{
      if (Array.from(branch.querySelectorAll(priceSelectors)).some(visible)) return true;
      branch = branch.parentElement;
    }}
    return false;
  }};
  if (normalizedHeading && visibleHeadings.some(isCompetingHeading)) {{
    return {{ok: false, reason: 'ambiguous_detail_scope'}};
  }}
  const availabilitySelectors = [
    '[itemprop="availability"]',
    '[class*="availability" i]',
    '[id*="availability" i]',
  ];
  const availabilityBelongsToSelectedRecord = (element) => {{
    if (candidateRoots.some((candidate) => (
      candidate.contains(element)
      && !candidate.contains(titleElement)
    ))) return false;
    let current = element.parentElement;
    while (current && initialRoot.contains(current)) {{
      if (current.contains(titleElement)) return true;
      const hasLinkedRecordIdentity = Array.from(current.querySelectorAll(
        'h1 a[href], h2 a[href], h3 a[href], [role="heading"] a[href], [itemprop="name"] a[href]'
      )).some(visible);
      const hasPriceEvidence = Array.from(current.querySelectorAll(priceSelectors)).some(
        (price) => price.matches('meta, link') || visible(price)
      );
      if (hasLinkedRecordIdentity && hasPriceEvidence) return false;
      current = current.parentElement;
    }}
    return true;
  }};
  let availabilityScope = root;
  if (root !== initialRoot && root.contains(titleElement)) {{
    let candidate = root.parentElement;
    while (candidate && initialRoot.contains(candidate)) {{
      const hasEligibleSiblingAvailability = availabilitySelectors.some(
        (selector) => Array.from(candidate.querySelectorAll(selector)).some((element) => {{
          if (root.contains(element) || !availabilityBelongsToSelectedRecord(element)) {{
            return false;
          }}
          const value = compact(
            element.getAttribute('content')
            || element.getAttribute('href')
            || element.getAttribute('value')
            || element.getAttribute('aria-label')
            || element.textContent,
            600,
          );
          return Boolean(value && (element.matches('meta, link') || visible(element)));
        }})
      );
      if (hasEligibleSiblingAvailability) {{
        availabilityScope = candidate;
        break;
      }}
      if (candidate === initialRoot) break;
      candidate = candidate.parentElement;
    }}
  }}
  const recordLikePeerGroups = new Map();
  if (root === initialRoot && !containingCandidate && !primaryContainer) {{
    for (const anchor of Array.from(root.querySelectorAll('a[href]')).filter(visible)) {{
      const anchorText = compact(anchor.textContent, 300);
      if (!anchorText) continue;
      let container = anchor.parentElement;
      while (container && container !== root) {{
        const containerText = compact(container.innerText || container.textContent, 1600);
        const visibleLinks = Array.from(container.querySelectorAll('a[href]')).filter(visible);
        if (
          visibleLinks.length <= 3
          && containerText.length >= anchorText.length + 20
          && containerText.length <= 1400
        ) {{
          const parent = container.parentElement;
          if (parent) {{
            const peers = recordLikePeerGroups.get(parent) || new Set();
            peers.add(container);
            recordLikePeerGroups.set(parent, peers);
          }}
          break;
        }}
        container = container.parentElement;
      }}
    }}
  }}
  const repeatedRecordLikePeers = Math.max(
    0,
    ...Array.from(recordLikePeerGroups.values()).map((peers) => peers.size),
  );
  const linkedSubheadings = Array.from(root.querySelectorAll(
    'h1 a[href], h2 a[href], h3 a[href], [itemprop="name"] a[href], [role="heading"] a[href]'
  ))
    .filter(visible);
  const namedRecordSignals = Array.from(root.querySelectorAll('[itemprop="name"]')).filter(visible);
  const unrelatedCandidateWithoutPrimaryScope = Boolean(
    primaryHeadings.length === 1
    && candidateRoots.length
    && !containingCandidate
    && !primaryContainer
  );
  if (
    (!primaryContainer && candidateRoots.length > 1)
    || linkedSubheadings.length > 1
    || namedRecordSignals.length > 1
    || repeatedRecordLikePeers > 1
    || unrelatedCandidateWithoutPrimaryScope
  ) {{
    return {{
      ok: false,
      reason: 'ambiguous_detail_scope',
      selector: rootSelector || null,
      candidate_count: Math.max(
        candidateRoots.length,
        linkedSubheadings.length,
        repeatedRecordLikePeers,
      ),
      page: {{url: location.href, title: document.title}},
    }};
  }}
  const firstVisible = (selectors) => {{
    for (const query of selectors) {{
      for (const element of Array.from(root.querySelectorAll(query))) {{
        if (!visible(element)) continue;
        const value = compact(element.getAttribute('content') || element.textContent, 800);
        if (value) return value;
      }}
    }}
    return '';
  }};
  const firstContent = (
    selectors,
    {{
      requirePaintedDom = false,
      preferCurrent = false,
      returnMatch = false,
      scope = root,
      candidateFilter = null,
    }} = {{}},
  ) => {{
    const candidates = [];
    const seen = new Set();
    for (const query of selectors) {{
      for (const element of Array.from(scope.querySelectorAll(query))) {{
        if (seen.has(element) || (candidateFilter && !candidateFilter(element))) continue;
        seen.add(element);
        candidates.push(element);
      }}
    }}
    const structuredStateRank = (element) => {{
      let hasExplicitState = false;
      let isSelected = false;
      if (element.hasAttribute('aria-current')) {{
        hasExplicitState = true;
        const value = element.getAttribute('aria-current')?.trim().toLocaleLowerCase() || '';
        if (value && value !== 'false') isSelected = true;
      }}
      if (element.hasAttribute('aria-selected')) {{
        hasExplicitState = true;
        if (element.getAttribute('aria-selected')?.trim().toLocaleLowerCase() === 'true') {{
          isSelected = true;
        }}
      }}
      for (const attribute of ['data-current', 'data-selected']) {{
        if (!element.hasAttribute(attribute)) continue;
        hasExplicitState = true;
        const value = element.getAttribute(attribute)?.trim().toLocaleLowerCase() || '';
        if (value !== 'false' && value !== '0') isSelected = true;
      }}
      if (isSelected) return 2;
      return hasExplicitState ? 0 : null;
    }};
    const inheritedStructuredStateRank = (element) => {{
      let current = element;
      while (current && scope.contains(current)) {{
        const rank = structuredStateRank(current);
        if (rank !== null) return rank;
        if (current === scope) break;
        current = current.parentElement;
      }}
      return 1;
    }};
    const orderedCandidates = preferCurrent
      ? candidates
          .map((element, index) => ({{
            element,
            index,
            rank: inheritedStructuredStateRank(element),
          }}))
          .sort((left, right) => right.rank - left.rank || left.index - right.index)
          .map((candidate) => candidate.element)
      : candidates;
    for (const element of orderedCandidates) {{
        const structuredMetadata = element.matches('meta, link');
        if (requirePaintedDom && !structuredMetadata) {{
          const value = paintedText(element, 1200);
          if (value) return returnMatch ? {{value, element}} : value;
          continue;
        }}
        const value = compact(
          element.getAttribute('content') ||
          (element.matches('link') ? element.getAttribute('href') : '') ||
          element.getAttribute('value') ||
          element.getAttribute('aria-label') ||
          element.textContent,
          1200,
        );
        if (value) return returnMatch ? {{value, element}} : value;
    }}
    return returnMatch ? null : '';
  }};
  const textNodeIsPainted = (node) => {{
    const parent = node && node.parentElement;
    if (!parent || !paintVisible(parent)) return false;
    const value = String(node.nodeValue || '');
    if (!value.trim()) return false;
    const style = window.getComputedStyle(parent);
    const shadow = String(style.textShadow || '').trim();
    const strokeWidth = Number.parseFloat(style.webkitTextStrokeWidth || '0');
    const shadowPaints = shadow !== 'none' && !paintValueIsFullyTransparent(shadow);
    const strokePaints = strokeWidth > 0
      && !paintValueIsFullyTransparent(style.webkitTextStrokeColor);
    const cssLayers = (value) => {{
      const layers = [];
      let depth = 0;
      let current = '';
      for (const character of String(value || '')) {{
        if (character === '(') depth += 1;
        if (character === ')') depth = Math.max(0, depth - 1);
        if (character === ',' && depth === 0) {{
          layers.push(current.trim());
          current = '';
          continue;
        }}
        current += character;
      }}
      if (current.trim() || !layers.length) layers.push(current.trim());
      return layers.filter(Boolean);
    }};
    const clipLayers = cssLayers(
      style.webkitBackgroundClip || style.backgroundClip
    );
    const cssTokens = (value) => {{
      const tokens = [];
      let depth = 0;
      let current = '';
      for (const character of String(value || '').trim()) {{
        if (/\\s/u.test(character) && depth === 0) {{
          if (current) tokens.push(current);
          current = '';
          continue;
        }}
        current += character;
        if (character === '(') depth += 1;
        if (character === ')') depth = Math.max(0, depth - 1);
      }}
      if (current) tokens.push(current);
      return tokens;
    }};
    const numericCssValue = (token, basis, {{autoValue = basis}} = {{}}) => {{
      const normalized = String(token || '').trim().toLocaleLowerCase();
      if (normalized === 'auto') return autoValue;
      const calcMatch = normalized.match(
        /^calc\\(\\s*([+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+))%\\s*([+-])\\s*([0-9]+(?:\\.[0-9]*)?|\\.[0-9]+)px\\s*\\)$/u
      );
      if (calcMatch) {{
        return (
          basis * Number(calcMatch[1]) / 100
          + Number(calcMatch[3]) * (calcMatch[2] === '-' ? -1 : 1)
        );
      }}
      const match = normalized.match(
        /^([+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+))(px|%)?$/u
      );
      if (!match) return Number.NaN;
      const amount = Number(match[1]);
      if (!match[2] && amount !== 0) return Number.NaN;
      return match[2] === '%' ? basis * amount / 100 : amount;
    }};
    const backgroundImageSize = (value, rect) => {{
      const tokens = cssTokens(value || 'auto');
      if (!tokens.length) return null;
      if (tokens.length === 1 && /^(?:cover|contain)$/u.test(tokens[0])) {{
        return [rect.width, rect.height];
      }}
      const width = numericCssValue(tokens[0], rect.width);
      const height = numericCssValue(tokens[1] || 'auto', rect.height);
      if (![width, height].every(Number.isFinite)) return null;
      return [width, height];
    }};
    const positionComponent = (token, axis) => {{
      const normalized = String(token || '').trim().toLocaleLowerCase();
      if (normalized === 'center') return {{percent: 0.5, pixels: 0}};
      if (normalized === 'left' || normalized === 'top') {{
        return {{percent: 0, pixels: 0}};
      }}
      if (normalized === 'right' || normalized === 'bottom') {{
        return {{percent: 1, pixels: 0}};
      }}
      const calcMatch = normalized.match(
        /^calc\\(\\s*([+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+))%\\s*([+-])\\s*([0-9]+(?:\\.[0-9]*)?|\\.[0-9]+)px\\s*\\)$/u
      );
      if (calcMatch) {{
        return {{
          percent: Number(calcMatch[1]) / 100,
          pixels: Number(calcMatch[3]) * (calcMatch[2] === '-' ? -1 : 1),
        }};
      }}
      const match = normalized.match(
        /^([+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+))(px|%)?$/u
      );
      if (!match) return null;
      const amount = Number(match[1]);
      if (!match[2] && amount !== 0) return null;
      return match[2] === '%'
        ? {{percent: amount / 100, pixels: 0}}
        : {{percent: 0, pixels: amount}};
    }};
    const edgePositionComponent = (edge, distance, axis) => {{
      const anchor = positionComponent(edge, axis);
      const offset = numericCssValue(distance, 0, {{autoValue: Number.NaN}});
      if (!anchor || !Number.isFinite(offset)) return null;
      const reverse = edge === 'right' || edge === 'bottom';
      return {{percent: anchor.percent, pixels: reverse ? -offset : offset}};
    }};
    const backgroundPosition = (value) => {{
      const tokens = cssTokens(value || '0% 0%');
      if (
        tokens.length >= 4
        && /^(?:left|right)$/u.test(tokens[0])
        && /^(?:top|bottom)$/u.test(tokens[2])
      ) {{
        return [
          edgePositionComponent(tokens[0], tokens[1], 'x'),
          edgePositionComponent(tokens[2], tokens[3], 'y'),
        ];
      }}
      if (tokens.length === 1) {{
        if (/^(?:top|bottom)$/u.test(tokens[0])) {{
          return [positionComponent('center', 'x'), positionComponent(tokens[0], 'y')];
        }}
        return [positionComponent(tokens[0], 'x'), positionComponent('center', 'y')];
      }}
      return [
        positionComponent(tokens[0] || '0%', 'x'),
        positionComponent(tokens[1] || '0%', 'y'),
      ];
    }};
    const repeatedAxes = (value) => {{
      const tokens = cssTokens(value || 'repeat').map((token) => token.toLocaleLowerCase());
      if (tokens[0] === 'repeat-x') return [true, false];
      if (tokens[0] === 'repeat-y') return [false, true];
      const repeats = (token) => token !== 'no-repeat';
      return [repeats(tokens[0] || 'repeat'), repeats(tokens[1] || tokens[0] || 'repeat')];
    }};
    const backgroundLayerCanPaint = (size, position, repeat, rect) => {{
      const container = [rect.width, rect.height];
      const imageSize = backgroundImageSize(size, rect);
      const offsets = backgroundPosition(position);
      const repeats = repeatedAxes(repeat);
      if (
        !imageSize
        || offsets.some((offset) => !offset)
        || container.some((dimension) => !(dimension > 0))
      ) return false;
      return imageSize.every((dimension, axis) => {{
        if (!(dimension > 0)) return false;
        if (repeats[axis]) return true;
        const offset = (
          (container[axis] - dimension) * offsets[axis].percent
          + offsets[axis].pixels
        );
        return offset < container[axis] && offset + dimension > 0;
      }});
    }};
    const imageLayers = cssLayers(style.backgroundImage);
    const sizeLayers = cssLayers(style.backgroundSize || 'auto');
    const positionLayers = cssLayers(style.backgroundPosition || '0% 0%');
    const repeatLayers = cssLayers(style.backgroundRepeat || 'repeat');
    const parentRect = parent.getBoundingClientRect();
    const layerValue = (layers, index, fallback) => (
      layers.length ? layers[index % layers.length] : fallback
    );
    const backgroundImagePaints = imageLayers.some((image, index) => (
      layerValue(clipLayers, index, '').toLocaleLowerCase() === 'text'
      && !paintValueIsFullyTransparent(image)
      && backgroundLayerCanPaint(
        layerValue(sizeLayers, index, 'auto'),
        layerValue(positionLayers, index, '0% 0%'),
        layerValue(repeatLayers, index, 'repeat'),
        parentRect,
      )
    ));
    const colorClip = layerValue(
      clipLayers,
      Math.max(0, imageLayers.length - 1),
      '',
    ).toLocaleLowerCase();
    const backgroundPaints = backgroundImagePaints || (
      colorClip === 'text'
      && !paintValueIsFullyTransparent(style.backgroundColor)
    );
    const textFillIsTransparent = Boolean(
      style.webkitTextFillColor
      && paintAlphaIsZero(style.webkitTextFillColor)
    );
    if (
      (paintAlphaIsZero(style.color) || textFillIsTransparent)
      && !shadowPaints
      && !strokePaints
      && !backgroundPaints
    ) return false;
    const range = document.createRange();
    range.selectNodeContents(node);
    return Array.from(range.getClientRects()).some((rect) => (
      rect.width > 0
      && rect.height > 0
      && rect.right + window.scrollX > 0
      && rect.bottom + window.scrollY > 0
    ));
  }};
  const paintedText = (element, limit = 160) => {{
    const values = [];
    const walker = document.createTreeWalker(element, NodeFilter.SHOW_TEXT);
    while (walker.nextNode()) {{
      if (textNodeIsPainted(walker.currentNode)) {{
        values.push(walker.currentNode.nodeValue || '');
      }}
    }}
    return compact(values.join(''), limit);
  }};
  const title = compact(
    titleElement && root.contains(titleElement)
      ? (titleElement.getAttribute('content') || paintedText(titleElement, 800))
      : '',
    800,
  );
  const priceValue = (element) => {{
    const accessibleValue = element.getAttribute('aria-label');
    return compact(
      element.getAttribute('content')
      || element.getAttribute('data-price')
      || element.getAttribute('value')
      || (
        accessibleValue
        && accessiblePriceHasPaintedCorroboration(element, accessibleValue)
          ? accessibleValue
          : ''
      )
      || paintedText(element, 160),
      160,
    );
  }};
  const amountPattern = '\\\\p{{Nd}}(?:[\\\\p{{Nd}}\\\\s.,\\'’٬٫]*\\\\p{{Nd}})?';
  const priceDecimalDigitMap = new Map(
    Array.from({{length: 10}}, (_unused, digit) => [String(digit), String(digit)])
  );
  if (typeof Intl.supportedValuesOf === 'function') {{
    for (const numberingSystem of Intl.supportedValuesOf('numberingSystem')) {{
      try {{
        const formatter = new Intl.NumberFormat('en', {{
          numberingSystem,
          useGrouping: false,
          maximumFractionDigits: 0,
        }});
        for (let digit = 0; digit <= 9; digit += 1) {{
          const rendered = formatter.format(digit).normalize('NFKC');
          const digits = Array.from(rendered).filter((character) => /\\p{{Nd}}/u.test(character));
          if (digits.length === 1) priceDecimalDigitMap.set(digits[0], String(digit));
        }}
      }} catch (_error) {{
        // Ignore numbering systems that this browser cannot format.
      }}
    }}
  }}
  const canonicalPriceDigits = (value) => Array.from(String(value || ''))
    .map((character) => priceDecimalDigitMap.get(character) || character)
    .join('');
  const supportedCurrencyCodes = new Set(
    typeof Intl.supportedValuesOf === 'function'
      ? Intl.supportedValuesOf('currency').map((value) => String(value).toUpperCase())
      : []
  );
  const validLocaleTag = (value) => {{
    const locale = String(value || '').trim();
    if (!locale) return '';
    try {{
      return new Intl.Locale(locale).toString();
    }} catch (_error) {{
      return '';
    }}
  }};
  const declaredPageLocale = validLocaleTag(
    document.documentElement && document.documentElement.lang
  );
  const pageLocales = declaredPageLocale
    ? [declaredPageLocale]
    : Array.from(new Set([
      ...(Array.isArray(navigator.languages) ? navigator.languages : []),
      navigator.language,
    ].map(validLocaleTag).filter(Boolean)));
  const pageRegionCurrencyCodes = (() => {{
    const codes = new Set();
    for (const locale of pageLocales) {{
      try {{
        const region = new Intl.Locale(locale).maximize().region;
        if (!region) continue;
        for (const code of supportedCurrencyCodes) {{
          if (code.startsWith(region)) codes.add(code);
        }}
      }} catch (_error) {{
        // Ignore invalid or unsupported page locale tags.
      }}
    }}
    return codes;
  }})();
  const canonicalCurrencyMarker = (value) => String(value || '')
    .normalize('NFKC')
    .toLocaleLowerCase()
    .replace(/[\\s\\p{{Cf}}\\p{{P}}]+/gu, '')
    .trim();
  const currencyLocales = (code) => {{
    const locales = new Set(pageLocales);
    try {{
      locales.add(
        new Intl.Locale('und-' + String(code || '').slice(0, 2))
          .maximize()
          .toString()
      );
    }} catch (_error) {{
      // Some non-geographic currency codes do not imply a usable locale.
    }}
    if (!locales.size) locales.add(undefined);
    return locales;
  }};
  const currencyMarkerOwners = (() => {{
    const owners = new Map();
    const add = (value, code) => {{
      const marker = canonicalCurrencyMarker(value);
      if (!marker) return;
      if (!owners.has(marker)) owners.set(marker, new Set());
      owners.get(marker).add(code);
    }};
    for (const code of supportedCurrencyCodes) {{
      add(code, code);
      for (const locale of currencyLocales(code)) {{
        for (const currencyDisplay of ['symbol', 'narrowSymbol', 'name']) {{
          try {{
            const part = new Intl.NumberFormat(locale, {{
              style: 'currency', currency: code, currencyDisplay,
            }}).formatToParts(1).find((candidate) => candidate.type === 'currency');
            if (!part || !part.value) continue;
            add(part.value, code);
            if (/\\p{{Sc}}/u.test(part.value)) {{
              add(code.slice(0, 2) + part.value, code);
            }}
            const letterRuns = part.value.match(/\\p{{L}}+/gu) || [];
            const terminalRun = letterRuns[letterRuns.length - 1] || '';
            const characters = Array.from(terminalRun);
            if (characters.some((character) => character.codePointAt(0) > 127)) {{
              for (let length = 3; length <= Math.min(4, characters.length); length += 1) {{
                add(characters.slice(0, length).join(''), code);
              }}
            }}
            if (/[\\p{{Script=Han}}\\p{{Script=Hangul}}]/u.test(terminalRun)) {{
              add(terminalRun, code);
            }}
            if (/\\p{{Script=Han}}/u.test(terminalRun) && characters.length > 1) {{
              add(characters[characters.length - 1], code);
            }}
          }} catch (_error) {{
            // Ignore unsupported locale/currency display combinations.
          }}
        }}
      }}
    }}
    return owners;
  }})();
  const localizedCurrencyMarker = (value) => (
    currencyMarkerOwners.has(canonicalCurrencyMarker(value))
  );
  const validCurrencyMarker = (value) => {{
    const marker = String(value || '').trim();
    if (!marker) return false;
    if (/^(?:[A-Z]{{3}})$/u.test(marker)) {{
      return supportedCurrencyCodes.has(marker.toUpperCase());
    }}
    if (/^[A-Za-z]$/u.test(marker)) return false;
    return localizedCurrencyMarker(marker);
  }};
  const normalizedCompletePriceValue = (
    value,
    structured = false,
    strongVisual = false,
  ) => {{
    const normalized = String(value || '').normalize('NFKC').trim();
    if (!/\\p{{Nd}}/u.test(normalized)) return '';
    const amountOnly = new RegExp('^(?:' + amountPattern + ')$', 'u');
    if (amountOnly.test(normalized)) {{
      if (structured) return normalized;
      return (
        strongVisual
        && new RegExp('[.,٫]\\\\p{{Nd}}{{1,4}}$', 'u').test(normalized)
      ) ? normalized : '';
    }}
    const prefixed = normalized.match(
      new RegExp('^(.+?)\\\\s*(' + amountPattern + ')$', 'u')
    );
    if (prefixed && validCurrencyMarker(prefixed[1])) {{
      const marker = prefixed[1].trim();
      if (/\\p{{Sc}}/u.test(marker)) {{
        return marker + prefixed[2].replace(/\\s*([.,٫])\\s*/gu, '$1');
      }}
      return normalized;
    }}
    const suffixed = normalized.match(
      new RegExp('^(' + amountPattern + ')\\\\s*(.+?)$', 'u')
    );
    if (suffixed && validCurrencyMarker(suffixed[2])) return normalized;

    const markerCandidates = (segment, fromEnd) => {{
      const characters = Array.from(segment);
      const candidates = [];
      for (let index = 0; index < characters.length; index += 1) {{
        const rawMarker = (
          fromEnd
            ? characters.slice(index).join('')
            : characters.slice(0, characters.length - index).join('')
        );
        const marker = rawMarker.trim();
        const boundaryCharacter = fromEnd
          ? characters[index - 1]
          : characters[characters.length - index];
        const asciiLetterMarker = /[A-Za-z]/u.test(marker);
        if (
          marker
          && validCurrencyMarker(marker)
          && !(
            asciiLetterMarker
            && boundaryCharacter
            && /[\\p{{L}}\\p{{N}}]/u.test(boundaryCharacter)
          )
        ) {{
          candidates.push({{
            marker,
            consumedLength: Array.from(rawMarker).length,
          }});
        }}
      }}
      candidates.sort(
        (left, right) => (
          Array.from(right.marker).length - Array.from(left.marker).length
        )
      );
      return candidates;
    }};
    const hasSubstantiveRemainder = (value) => /[\\p{{L}}\\p{{N}}\\p{{Sc}}]/u.test(
      String(value || '')
    );
    const amountMatches = Array.from(
      normalized.matchAll(new RegExp(amountPattern, 'gu'))
    );
    const monetaryTokens = [];
    for (const match of amountMatches) {{
      const amount = match[0];
      const start = Number(match.index || 0);
      const end = start + amount.length;
      const beforeMarkers = markerCandidates(normalized.slice(0, start), true);
      if (beforeMarkers.length) {{
        monetaryTokens.push({{
          marker: beforeMarkers[0].marker,
          markerBefore: true,
          start: start - beforeMarkers[0].consumedLength,
          end,
          amount,
        }});
      }}
      const afterText = normalized.slice(end);
      const afterMarkers = markerCandidates(afterText, false);
      if (afterMarkers.length) {{
        monetaryTokens.push({{
          marker: afterMarkers[0].marker,
          markerBefore: false,
          start,
          end: end + afterMarkers[0].consumedLength,
          amount,
        }});
      }}
    }}
    const uniqueTokens = monetaryTokens.filter((token, index, tokens) => (
      tokens.findIndex((candidate) => (
        candidate.start === token.start
        && candidate.end === token.end
        && canonicalCurrencyMarker(candidate.marker) === canonicalCurrencyMarker(token.marker)
      )) === index
    ));
    if (uniqueTokens.length !== 1) return '';
    const token = uniqueTokens[0];
    const beforeRemainder = normalized.slice(0, Math.max(0, token.start));
    const afterRemainder = normalized.slice(token.end);
    if (hasSubstantiveRemainder(afterRemainder)) return '';
    const strongVisualLeadingLabel = (
      strongVisual
      && !/\\p{{Nd}}/u.test(beforeRemainder)
    );
    if (
      hasSubstantiveRemainder(beforeRemainder)
      && !/\\p{{L}}/u.test(token.marker)
      // An exact price field may include a nonnumeric label before one terminal amount.
      && !strongVisualLeadingLabel
    ) return '';
    return normalized.slice(Math.max(0, token.start), token.end).trim();
  }};
  const completePriceValue = (value, structured = false, strongVisual = false) => Boolean(
    normalizedCompletePriceValue(value, structured, strongVisual)
  );
  const accessiblePriceHasPaintedCorroboration = (element, value) => {{
    const normalized = normalizedCompletePriceValue(value, false, false);
    const rendered = paintedText(element, 160);
    if (!normalized || !rendered) return false;
    const normalizedDigits = canonicalPriceDigits(normalized).replace(/[^0-9]/g, '');
    const renderedDigits = canonicalPriceDigits(rendered).replace(/[^0-9]/g, '');
    if (!normalizedDigits || normalizedDigits !== renderedDigits) return false;
    const marker = canonicalCurrencyMarker(
      canonicalPriceDigits(normalized).replace(/[0-9\\s.,'’٬٫]/g, '')
    );
    const renderedMarker = canonicalCurrencyMarker(
      canonicalPriceDigits(rendered).replace(/[0-9\\s.,'’٬٫]/g, '')
    );
    return Boolean(marker && renderedMarker.includes(marker));
  }};
  const accessiblePriceHasPaintedMonetaryContext = (element) => Boolean(
    normalizedCompletePriceValue(paintedText(element, 160), false, true)
  );
  const semanticallyExposed = (element, boundary) => {{
    let current = element;
    while (current && current !== boundary) {{
      if (current.getAttribute && current.getAttribute('aria-hidden') === 'true') return false;
      const style = window.getComputedStyle(current);
      if (
        style.visibility === 'hidden'
        || style.display === 'none'
        || style.contentVisibility === 'hidden'
        || Number.parseFloat(style.opacity) === 0
        || styleSuppressesPaint(current, style)
      ) return false;
      if (
        typeof current.checkVisibility === 'function'
        && !current.checkVisibility({{
          checkOpacity: true,
          checkVisibilityCSS: true,
          contentVisibilityAuto: true,
        }})
      ) return false;
      current = current.parentElement;
    }}
    return true;
  }};
  const matchedPriceElements = Array.from(root.querySelectorAll(priceSelectors));
  const allPriceElements = [
    ...matchedPriceElements.filter((element) => element.matches('[itemprop~="price"], [data-price]')).slice(0, 80),
    ...matchedPriceElements.filter((element) => !element.matches('[itemprop~="price"], [data-price]')).slice(0, 160),
  ].filter((element, index, elements) => elements.indexOf(element) === index);
  const isAttributePrice = (element) => element.matches(
    '[itemprop~="price"], [data-price]'
  );
  const isExactVisualPrice = (element) => Boolean(
    Array.from(element.classList || []).some((name) => name.toLocaleLowerCase() === 'price')
    || String(element.id || '').toLocaleLowerCase() === 'price'
  );
  const isStrongVisualPrice = (element) => element.matches(priceSelectors);
  const schemaAwarePriceValue = (element, explicitValue = null) => {{
    const value = explicitValue === null ? priceValue(element) : compact(explicitValue, 160);
    if (!element.matches('[itemprop~="price"]')) return value;
    const owner = element.closest('[itemscope]') || element.parentElement;
    if (!owner || !root.contains(owner)) return value;
    const currencyElement = Array.from(
      owner.querySelectorAll('[itemprop~="priceCurrency"]')
    ).find((candidate) => candidate.closest('[itemscope]') === owner);
    if (!currencyElement) return value;
    const currency = compact(
      currencyElement.getAttribute('content')
      || currencyElement.getAttribute('value')
      || currencyElement.textContent,
      16,
    ).toUpperCase();
    if (!supportedCurrencyCodes.has(currency)) return value;
    if (!new RegExp('^(?:' + amountPattern + ')$', 'u').test(value)) return value;
    return currency + ' ' + value;
  }};
  const ambiguousSplitAmount = (element, value) => {{
    if (/[.,٫]\\s*\\p{{Nd}}{{1,4}}(?:\\D*)$/u.test(String(value || ''))) return false;
    const directNumericTextParts = Array.from(element.childNodes || []).filter(
      (candidate) => (
        candidate.nodeType === Node.TEXT_NODE
        && /\\p{{Nd}}/u.test(String(candidate.nodeValue || ''))
      )
    );
    const numericLeaves = Array.from(element.querySelectorAll('*')).filter((candidate) => {{
      if (!paintVisible(candidate)) return false;
      if (!/^\\p{{Nd}}+$/u.test(String(candidate.textContent || '').trim())) return false;
      return !Array.from(candidate.children).some(
        (child) => /\\p{{Nd}}/u.test(String(child.textContent || ''))
      );
    }});
    return directNumericTextParts.length + numericLeaves.length >= 2;
  }};
  const rawPriceSources = [];
  const addRawPriceSource = (element, value, source, structured, rendered) => {{
    const strictNormalizedValue = normalizedCompletePriceValue(
      value,
      structured,
      false,
    );
    const labeledVisual = Boolean(
      !strictNormalizedValue
      && !structured
      && isStrongVisualPrice(element)
    );
    const normalizedValue = strictNormalizedValue || (
      labeledVisual
        ? normalizedCompletePriceValue(value, false, true)
        : ''
    );
    if (!normalizedValue) return;
    if (labeledVisual && !isExactVisualPrice(element)) {{
      const marker = canonicalCurrencyMarker(
        canonicalPriceDigits(normalizedValue).replace(/[0-9\\s.,'’٬٫]/g, '')
      );
      if (!marker || !validCurrencyMarker(marker)) return;
    }}
    if (rendered && ambiguousSplitAmount(element, normalizedValue)) return;
    if (rawPriceSources.some(
      (candidate) => candidate.element === element && candidate.value === normalizedValue
    )) return;
    rawPriceSources.push({{
      element,
      value: normalizedValue,
      source,
      structured,
      labeledVisual,
    }});
  }};
  for (const element of allPriceElements.filter(isAttributePrice)) {{
    if (element.tagName !== 'META' && !paintVisible(element)) continue;
    addRawPriceSource(
      element,
      schemaAwarePriceValue(element),
      element.matches('[itemprop~="price"]') ? 'schema_property' : 'dom_attribute',
      true,
      false,
    );
  }}
  const visualPriceRoots = allPriceElements
    .filter((element) => !isAttributePrice(element))
    .filter((element, _index, candidates) =>
      !candidates.some((candidate) => candidate !== element && candidate.contains(element))
  );
  for (const element of visualPriceRoots) {{
    if (!paintVisible(element)) continue;
    const atomicElements = [element, ...Array.from(element.querySelectorAll('*'))]
      .filter((candidate) => semanticallyExposed(candidate, root))
      .map((candidate) => ({{
        element: candidate,
        value: schemaAwarePriceValue(candidate),
        structured: isAttributePrice(candidate),
      }}))
      .filter((candidate) => completePriceValue(
        candidate.value,
        candidate.structured,
        isStrongVisualPrice(candidate.element),
      ) && !ambiguousSplitAmount(candidate.element, candidate.value));
    const deepestAtomicElements = atomicElements.filter(
      (candidate) => !atomicElements.some(
        (other) => other !== candidate && candidate.element.contains(other.element)
      )
    );
    const sources = deepestAtomicElements.length
      ? deepestAtomicElements
      : [{{element, value: priceValue(element), structured: false}}];
    for (const source of sources) {{
      addRawPriceSource(
        source.element,
        source.value,
        source.structured ? 'dom_attribute' : 'rendered_dom',
        source.structured,
        !source.structured,
      );
    }}
  }}
  for (const element of allPriceElements) {{
    if (element.tagName === 'META' || !paintVisible(element)) continue;
    const renderedValue = paintedText(element, 160);
    if (renderedValue) {{
      addRawPriceSource(element, renderedValue, 'rendered_dom', false, true);
    }}
    const ariaValue = compact(element.getAttribute('aria-label'), 160);
    if (ariaValue && accessiblePriceHasPaintedMonetaryContext(element)) {{
      addRawPriceSource(element, ariaValue, 'accessibility_attribute', false, false);
    }}
    const dataValue = compact(element.getAttribute('data-price'), 160);
    if (dataValue) {{
      addRawPriceSource(element, dataValue, 'dom_attribute', true, false);
    }}
  }}
  const schemaTypeName = (element) => {{
    const types = String(element.getAttribute('itemtype') || '').split(/\\s+/).filter(Boolean);
    for (const type of types) {{
      const name = String(type.split(/[\\/#]/).filter(Boolean).pop() || '').toLowerCase();
      if (name === 'offer' || name === 'product') return name;
    }}
    return '';
  }};
  const schemaPriceRole = (element) => {{
    if (!element.matches('[itemprop~="price"]')) return '';
    let current = element;
    while (current && root.contains(current)) {{
      const typeName = schemaTypeName(current);
      if (typeName === 'offer') return 'schema_offer_price';
      if (typeName === 'product') return 'schema_product_price';
      if (current !== element && current.matches('[itemprop~="offers"]')) {{
        return 'schema_offer_price';
      }}
      if (current === root) break;
      current = current.parentElement;
    }}
    return '';
  }};
  const selectedProductOwner = (() => {{
    let current = titleElement;
    while (current && root.contains(current)) {{
      if (schemaTypeName(current) === 'product') return current;
      if (current === root) break;
      current = current.parentElement;
    }}
    return null;
  }})();
  const directSelectionState = (element) => {{
    if (element.tagName === 'LABEL' && element.control) {{
      const delegated = directSelectionState(element.control);
      return delegated ? {{...delegated, group: element}} : null;
    }}
    const role = String(element.getAttribute('role') || '').toLocaleLowerCase();
    const nativeRadio = element.matches('input[type="radio"]');
    const nativeOption = element.matches('option');
    const offerControl = nativeRadio || nativeOption || role === 'radio' || role === 'option';
    if (!offerControl) return null;
    let state = '';
    for (const attribute of ['aria-selected', 'aria-checked']) {{
      const value = element.getAttribute(attribute);
      if (value === 'true') state = 'selected';
      if (value === 'false') state = 'unselected';
      if (state) break;
    }}
    if (!state && nativeRadio) state = element.checked ? 'selected' : 'unselected';
    if (!state && nativeOption) state = element.selected ? 'selected' : 'unselected';
    return state ? {{state, group: element, control: element}} : null;
  }};
  const offerControlHasPeers = (control) => {{
    if (!control) return false;
    if (control.matches('option')) {{
      return Boolean(control.closest('select')?.querySelectorAll('option').length >= 2);
    }}
    if (control.matches('input[type="radio"]')) {{
      const name = String(control.getAttribute('name') || '');
      if (name) {{
        const peers = Array.from(root.querySelectorAll('input[type="radio"]'))
          .filter((candidate) => String(candidate.getAttribute('name') || '') === name);
        if (peers.length >= 2) return true;
      }}
    }}
    let current = control.parentElement;
    let depth = 0;
    while (current && root.contains(current) && current !== root && depth < 4) {{
      const peers = current.querySelectorAll(
        'input[type="radio"], option, [role="radio"], [role="option"]'
      );
      if (peers.length >= 2) return true;
      current = current.parentElement;
      depth += 1;
    }}
    return false;
  }};
  const nearestLocalControl = (element, selector) => {{
    let current = element.parentElement;
    let depth = 0;
    while (current && root.contains(current) && current !== root && depth < 4) {{
      if (current.contains(titleElement)) break;
      const controls = Array.from(current.querySelectorAll(selector));
      const localPrices = Array.from(current.querySelectorAll(priceSelectors));
      if (controls.length === 1 && localPrices.length === 1) {{
        return {{control: controls[0], group: current}};
      }}
      current = current.parentElement;
      depth += 1;
    }}
    return null;
  }};
  const selectionContext = (element) => {{
    let current = element;
    while (current && root.contains(current)) {{
      const directState = directSelectionState(current);
      if (directState && offerControlHasPeers(directState.control)) return directState;
      if (current === root) break;
      current = current.parentElement;
    }}
    const local = nearestLocalControl(
      element,
      'input[type="radio"], option, [role="radio"], [role="option"]',
    );
    if (local) {{
      const state = directSelectionState(local.control);
      if (state && offerControlHasPeers(state.control)) return {{...state, group: local.group}};
    }}
    return {{state: '', group: null}};
  }};
  const nonOfferControlContext = (element) => {{
    let current = element;
    while (current && root.contains(current)) {{
      const role = String(current.getAttribute('role') || '').toLocaleLowerCase();
      if (
        role === 'checkbox'
        || role === 'switch'
        || current.matches('input[type="checkbox"]')
      ) return true;
      if (
        (role === 'radio' || role === 'option' || current.matches('input[type="radio"], option'))
        && !offerControlHasPeers(current)
      ) return true;
      if (
        current.tagName === 'LABEL'
        && current.control
        && current.control.matches('input[type="checkbox"]')
      ) return true;
      if (
        current.tagName === 'LABEL'
        && current.control
        && current.control.matches('input[type="radio"]')
        && !offerControlHasPeers(current.control)
      ) return true;
      if (current === root) break;
      current = current.parentElement;
    }}
    let local = element.parentElement;
    let depth = 0;
    while (local && root.contains(local) && local !== root && depth < 4) {{
      if (local.contains(titleElement)) break;
      const localCheckboxes = Array.from(
        local.querySelectorAll('input[type="checkbox"], [role="checkbox"], [role="switch"]')
      );
      const localPrices = Array.from(local.querySelectorAll(priceSelectors));
      const hasDirectCheckbox = localCheckboxes.some(
        (candidate) => candidate.parentElement === local
      );
      if (
        localCheckboxes.length === 1
        && localPrices.length >= 1
        && (hasDirectCheckbox || localPrices.length === 1)
      ) return true;
      local = local.parentElement;
      depth += 1;
    }}
    const localRadio = nearestLocalControl(
      element,
      'input[type="radio"], option, [role="radio"], [role="option"]',
    );
    return Boolean(
      localRadio
      && !offerControlHasPeers(localRadio.control)
    );
  }};
  const distinctRecordIsland = (element) => {{
    let current = element;
    while (current && root.contains(current)) {{
      const isBoundary = current.matches(
        'article, li, [role="article"], [role="listitem"], [itemprop~="itemListElement"], [itemscope]'
      );
      const schemaType = schemaTypeName(current);
      const offerRelation = current.closest('[itemprop~="offers"]');
      const isOwnedOffer = Boolean(
        selectedProductOwner
        && offerRelation
        && selectedProductOwner.contains(offerRelation)
        && (
          schemaType === 'offer'
          || current.matches('[itemprop~="offers"]')
        )
      );
      if (isBoundary && !current.contains(titleElement)) {{
        if (isOwnedOffer) {{
          current = current.parentElement;
          continue;
        }}
        const recordHeading = current.querySelector(
          'h1, h2, h3, [role="heading"], [itemprop~="name"]'
        );
        const selection = selectionContext(element);
        const isSelectableOfferBoundary = Boolean(
          selection.group
          && current.contains(selection.group)
          && !current.querySelector('a[href]')
        );
        if (isSelectableOfferBoundary) {{
          current = current.parentElement;
          continue;
        }}
        const ownRecordSignal = Boolean(
          schemaType === 'offer'
          || current.matches('[itemprop~="itemListElement"]')
          || recordHeading
          || current.querySelector('a[href]')
        );
        if (ownRecordSignal) return true;
      }}
      if (current === root) break;
      current = current.parentElement;
    }}
    return false;
  }};
  const struckOrListValue = (element) => {{
    let current = element;
    while (current && root.contains(current)) {{
      if (current.matches('s, del, [itemprop~="highPrice"], [itemprop~="lowPrice"]')) return true;
      const style = window.getComputedStyle(current);
      if (String(style.textDecorationLine || style.textDecoration || '').includes('line-through')) {{
        return true;
      }}
      if (current === root) break;
      current = current.parentElement;
    }}
    return false;
  }};
  const visualProminence = (element) => {{
    if (element.tagName === 'META' || !paintVisible(element)) return null;
    const visibleParts = [element, ...Array.from(element.querySelectorAll('*'))]
      .filter((candidate) => paintVisible(candidate) && semanticallyExposed(candidate, root));
    let prominentPart = element;
    let prominentScore = 0;
    for (const candidate of visibleParts) {{
      const candidateStyle = window.getComputedStyle(candidate);
      const candidateSize = Number.parseFloat(candidateStyle.fontSize) || 0;
      const candidateParsedWeight = Number.parseFloat(candidateStyle.fontWeight);
      const candidateWeight = Number.isFinite(candidateParsedWeight)
        ? candidateParsedWeight
        : (candidateStyle.fontWeight === 'bold' ? 700 : 400);
      const candidateScore = candidateSize
        * (0.75 + Math.min(900, Math.max(100, candidateWeight)) / 1600);
      if (candidateScore > prominentScore) {{
        prominentPart = candidate;
        prominentScore = candidateScore;
      }}
    }}
    const style = window.getComputedStyle(prominentPart);
    const rect = element.getBoundingClientRect();
    const fontSize = Number.parseFloat(style.fontSize) || 0;
    const parsedWeight = Number.parseFloat(style.fontWeight);
    const fontWeight = Number.isFinite(parsedWeight)
      ? parsedWeight
      : (style.fontWeight === 'bold' ? 700 : 400);
    return {{
      font_size_px: Math.round(fontSize * 100) / 100,
      font_weight: Math.round(fontWeight),
      area_px2: Math.round(Math.max(0, rect.width * rect.height)),
      score: prominentScore,
    }};
  }};
  const priceObservations = rawPriceSources.slice(0, 40).map((source) => {{
    const selection = selectionContext(source.element);
    const schemaRole = schemaPriceRole(source.element);
    const role = schemaRole
      || (selection.state === 'selected' ? 'selected_offer_price' : 'primary_record_price');
    const reasons = [];
    if (distinctRecordIsland(source.element)) reasons.push('distinct_record_island');
    if (struckOrListValue(source.element)) reasons.push('struck_or_list_value');
    if (selection.state === 'unselected') reasons.push('explicitly_unselected_offer');
    if (nonOfferControlContext(source.element)) reasons.push('non_offer_control_price');
    return {{
      ...source,
      role,
      roleRank: schemaRole ? 3 : (selection.state === 'selected' ? 2 : 1),
      selectionState: selection.state,
      selectionGroup: selection.group,
      prominence: visualProminence(source.element),
      reasons,
      eligible: reasons.length === 0,
    }};
  }});
  const nearestCommonAncestor = (left, right) => {{
    const ancestors = new Set();
    let current = left;
    while (current && root.contains(current)) {{
      ancestors.add(current);
      if (current === root) break;
      current = current.parentElement;
    }}
    current = right;
    while (current && root.contains(current)) {{
      if (ancestors.has(current)) return current;
      if (current === root) break;
      current = current.parentElement;
    }}
    return null;
  }};
  const distanceToAncestor = (element, ancestor) => {{
    let distance = 0;
    let current = element;
    while (current && current !== ancestor) {{
      distance += 1;
      current = current.parentElement;
    }}
    return current === ancestor ? distance : Number.POSITIVE_INFINITY;
  }};
  const sameLocalPriceContext = (left, right) => {{
    if (left.selectionGroup || right.selectionGroup) {{
      return Boolean(
        left.selectionGroup
        && right.selectionGroup
        && left.selectionGroup === right.selectionGroup
      );
    }}
    const ancestor = nearestCommonAncestor(left.element, right.element);
    if (!ancestor) return false;
    return distanceToAncestor(left.element, ancestor) + distanceToAncestor(right.element, ancestor) <= 6;
  }};
  const samePriceEvidenceContext = (left, right) => {{
    if (sameLocalPriceContext(left, right)) return true;
    return Boolean(
      (
        left.roleRank === 3
        && right.role === 'primary_record_price'
        && !right.selectionGroup
      )
      || (
        right.roleRank === 3
        && left.role === 'primary_record_price'
        && !left.selectionGroup
      )
    );
  }};
  const priceAmountIdentity = (value) => {{
    let numeric = (
      canonicalPriceDigits(String(value || '').normalize('NFKC'))
        .match(/[0-9]+(?:[.,'’٬٫][0-9]+)*/g) || []
    ).join('').replace(/[\\s'’٬]/g, '').replace(/٫/g, '.');
    if (!numeric) return '';
    const lastDot = numeric.lastIndexOf('.');
    const lastComma = numeric.lastIndexOf(',');
    let decimalIndex = -1;
    if (lastDot >= 0 && lastComma >= 0) {{
      decimalIndex = Math.max(lastDot, lastComma);
    }} else {{
      const separatorIndex = Math.max(lastDot, lastComma);
      if (separatorIndex >= 0) {{
        const trailingDigits = numeric.length - separatorIndex - 1;
        const separatorCount = (numeric.match(/[.,]/g) || []).length;
        if (separatorCount === 1 && trailingDigits === 3) {{
          return 'ambiguous:' + numeric;
        }}
        if (trailingDigits > 0 && trailingDigits !== 3) decimalIndex = separatorIndex;
      }}
    }}
    let whole;
    let fraction = '';
    if (decimalIndex >= 0) {{
      whole = numeric.slice(0, decimalIndex).replace(/[.,]/g, '');
      fraction = numeric.slice(decimalIndex + 1).replace(/[.,]/g, '').replace(/0+$/, '');
    }} else {{
      whole = numeric.replace(/[.,]/g, '');
    }}
    whole = whole.replace(/^0+/, '') || '0';
    return fraction ? whole + '.' + fraction : whole;
  }};
  const priceMarkerIdentity = (value) => canonicalCurrencyMarker(
    canonicalPriceDigits(String(value || '').normalize('NFKC'))
      .replace(/[0-9\\s.,'’٬٫]/g, '')
  );
  const priceMarkerOwners = (value) => {{
    const marker = priceMarkerIdentity(value);
    return marker ? (currencyMarkerOwners.get(marker) || new Set()) : new Set();
  }};
  const priceEvidenceConflicts = (leftValue, rightValue) => {{
    const leftAmount = priceAmountIdentity(leftValue);
    const rightAmount = priceAmountIdentity(rightValue);
    if (!leftAmount || !rightAmount) return false;
    if (leftAmount !== rightAmount) return true;
    const leftMarker = priceMarkerIdentity(leftValue);
    const rightMarker = priceMarkerIdentity(rightValue);
    if (!leftMarker || !rightMarker) return false;
    const leftOwners = priceMarkerOwners(leftValue);
    const rightOwners = priceMarkerOwners(rightValue);
    if (leftOwners.size && rightOwners.size) {{
      const ambiguousLocalizedMarker = (marker, owners) => Boolean(
        marker
        && /\\p{{L}}/u.test(marker)
        && !/\\p{{Sc}}/u.test(marker)
        && owners.size > 1
      );
      const leftAmbiguous = ambiguousLocalizedMarker(leftMarker, leftOwners);
      const rightAmbiguous = ambiguousLocalizedMarker(rightMarker, rightOwners);
      if (
        [...leftOwners].some((code) => rightOwners.has(code))
        && !leftAmbiguous
        && !rightAmbiguous
      ) return false;
      const ambiguousRegionalMarker = (marker, owners, otherOwners) => Boolean(
        ambiguousLocalizedMarker(marker, owners)
        && [...otherOwners].some((code) => pageRegionCurrencyCodes.has(code))
      );
      if (
        ambiguousRegionalMarker(leftMarker, leftOwners, rightOwners)
        || ambiguousRegionalMarker(rightMarker, rightOwners, leftOwners)
      ) return false;
      return true;
    }}
    return leftMarker !== rightMarker;
  }};
  for (const candidate of priceObservations) {{
    if (!candidate.labeledVisual) continue;
    const hasIndependentTypedOwnerPrice = priceObservations.some((other) => (
      other !== candidate
      && other.structured
      && !other.labeledVisual
      && other.eligible
      && samePriceEvidenceContext(candidate, other)
    ));
    if (!hasIndependentTypedOwnerPrice) {{
      candidate.reasons.push('uncorroborated_labeled_visual_price');
      candidate.eligible = false;
    }}
  }}
  let hasPriceConflict = false;
  for (const selected of priceObservations) {{
    if (
      !selected.eligible
      || selected.role !== 'selected_offer_price'
      || !selected.selectionGroup
    ) continue;
    for (const primary of priceObservations) {{
      if (
        !primary.eligible
        || primary.role !== 'primary_record_price'
        || primary.selectionGroup
      ) continue;
      const ambiguityRank = Math.max(selected.roleRank, primary.roleRank);
      selected.roleRank = ambiguityRank;
      primary.roleRank = ambiguityRank;
      selected.priceConflict = true;
      primary.priceConflict = true;
      hasPriceConflict = true;
    }}
  }}
  for (let leftIndex = 0; leftIndex < priceObservations.length; leftIndex += 1) {{
    const left = priceObservations[leftIndex];
    if (!left.eligible) continue;
    for (let rightIndex = leftIndex + 1; rightIndex < priceObservations.length; rightIndex += 1) {{
      const right = priceObservations[rightIndex];
      if (!right.eligible || !samePriceEvidenceContext(left, right)) continue;
      const evidenceChannelsConflict = left.element === right.element
        || left.roleRank === 3
        || right.roleRank === 3;
      if (!evidenceChannelsConflict) continue;
      if (!priceEvidenceConflicts(left.value, right.value)) continue;
      const conflictRank = Math.max(left.roleRank, right.roleRank);
      left.roleRank = conflictRank;
      right.roleRank = conflictRank;
      left.priceConflict = true;
      right.priceConflict = true;
      hasPriceConflict = true;
    }}
  }}
  const preliminaryStrongestPriceRole = Math.max(
    0,
    ...priceObservations
      .filter((candidate) => candidate.eligible && !candidate.priceConflict)
      .map((candidate) => candidate.roleRank),
  );
  const preliminaryLeaders = priceObservations.filter(
    (candidate) => (
      candidate.eligible
      && !candidate.priceConflict
      && candidate.roleRank === preliminaryStrongestPriceRole
    )
  );
  const preliminaryLeaderValues = Array.from(new Set(
    preliminaryLeaders.map((candidate) => candidate.value)
  ));
  if (preliminaryLeaderValues.length === 1) {{
    const leaderValue = preliminaryLeaderValues[0];
    const compatibleAliases = priceObservations.filter((candidate) => (
      candidate.eligible
      && !candidate.priceConflict
      && candidate.value !== leaderValue
      && !priceEvidenceConflicts(leaderValue, candidate.value)
    ));
    let aliasesConflict = false;
    for (let leftIndex = 0; leftIndex < compatibleAliases.length; leftIndex += 1) {{
      for (
        let rightIndex = leftIndex + 1;
        rightIndex < compatibleAliases.length;
        rightIndex += 1
      ) {{
        if (priceEvidenceConflicts(
          compatibleAliases[leftIndex].value,
          compatibleAliases[rightIndex].value,
        )) {{
          aliasesConflict = true;
        }}
      }}
    }}
    if (aliasesConflict) {{
      for (const candidate of [...preliminaryLeaders, ...compatibleAliases]) {{
        candidate.roleRank = preliminaryStrongestPriceRole;
        candidate.priceConflict = true;
      }}
      hasPriceConflict = true;
    }}
  }}
  for (const candidate of priceObservations) {{
    if (
      !candidate.eligible
      || !candidate.prominence
      || candidate.roleRank === 3
      || candidate.priceConflict
    ) continue;
    const dominantPeer = priceObservations.find((other) => {{
      if (
        other === candidate
        || !other.eligible
        || other.priceConflict
        || !other.prominence
        || other.roleRank !== candidate.roleRank
        || other.value === candidate.value
        || !sameLocalPriceContext(candidate, other)
      ) return false;
      return Boolean(
        other.prominence.font_size_px >= candidate.prominence.font_size_px * 1.35
        || (
          other.prominence.score >= candidate.prominence.score * 1.35
          && other.prominence.font_size_px > candidate.prominence.font_size_px
        )
      );
    }});
    if (dominantPeer) {{
      candidate.reasons.push('subordinate_visual_prominence');
      candidate.eligible = false;
    }}
  }}
  const strongestPriceRole = Math.max(
    0,
    ...priceObservations.filter((candidate) => candidate.eligible).map((candidate) => candidate.roleRank),
  );
  const strongestPriceValues = [];
  for (const candidate of priceObservations) {{
    if (!candidate.eligible || candidate.roleRank !== strongestPriceRole) continue;
    if (!strongestPriceValues.includes(candidate.value)) {{
      strongestPriceValues.push(candidate.value);
    }}
    if (strongestPriceValues.length >= 8) break;
  }}
  const strongestValuesAreEquivalent = strongestPriceValues.every(
    (left, leftIndex) => strongestPriceValues.slice(leftIndex + 1).every(
      (right) => !priceEvidenceConflicts(left, right)
    )
  );
  const priceCandidates = strongestValuesAreEquivalent
    ? strongestPriceValues.slice(0, 1)
    : [...strongestPriceValues];
  const priceAliases = strongestValuesAreEquivalent
    ? strongestPriceValues.slice(1)
    : [];
  if (priceCandidates.length === 1) {{
    const selectedPrice = priceCandidates[0];
    for (const candidate of priceObservations) {{
      if (
        !candidate.eligible
        || candidate.priceConflict
        || candidate.value === selectedPrice
        || priceEvidenceConflicts(selectedPrice, candidate.value)
        || priceAliases.some((alias) => priceEvidenceConflicts(alias, candidate.value))
      ) continue;
      if (!priceAliases.includes(candidate.value)) priceAliases.push(candidate.value);
      if (priceAliases.length >= 8) break;
    }}
  }}
  const auditPriceObservations = priceObservations.slice(0, 24).map((candidate) => {{
    const status = candidate.reasons.length
      ? 'excluded'
      : (candidate.roleRank === strongestPriceRole ? 'current_candidate' : 'superseded_role');
    const observation = {{
      value: candidate.value,
      source: candidate.source,
      role: candidate.role,
      role_rank: candidate.roleRank,
      status,
      reasons: [...candidate.reasons],
    }};
    if (candidate.selectionState) observation.offer_state = candidate.selectionState;
    if (candidate.priceConflict) observation.conflict = true;
    if (candidate.prominence) {{
      observation.prominence = {{
        font_size_px: candidate.prominence.font_size_px,
        font_weight: candidate.prominence.font_weight,
        area_px2: candidate.prominence.area_px2,
      }};
    }}
    return observation;
  }});
  const availabilityMatch = firstContent([
    '[itemprop="availability"]:not(meta):not(link)',
    '[class*="availability" i]',
    '[id*="availability" i]',
  ], {{
    requirePaintedDom: true,
    preferCurrent: true,
    returnMatch: true,
    scope: availabilityScope,
    candidateFilter: availabilityBelongsToSelectedRecord,
  }}) || firstContent([
    'link[itemprop="availability"]',
    'meta[itemprop="availability"]',
  ], {{
    returnMatch: true,
    scope: availabilityScope,
    candidateFilter: availabilityBelongsToSelectedRecord,
  }});
  const availabilitySourceUrl = (() => {{
    if (!availabilityMatch) return '';
    if (availabilityMatch.element.matches('link')) {{
      return String(availabilityMatch.element.href || availabilityMatch.value || '');
    }}
    if (!availabilityMatch.element.matches('meta')) return '';
    const value = String(availabilityMatch.value || '').trim();
    if (!/^(?:[a-z][a-z0-9+.-]*:|\\/\\/)/iu.test(value)) return '';
    try {{
      return new URL(value, location.href).href;
    }} catch (_error) {{
      return '';
    }}
  }})();
  const structuredUriLabel = (value) => {{
    try {{
      const parsed = new URL(value, location.href);
      const pathParts = parsed.pathname.split('/').filter(Boolean);
      const encoded = parsed.hash.slice(1) || pathParts[pathParts.length - 1] || '';
      const decoded = decodeURIComponent(encoded);
      return compact(
        decoded
          .replace(/([a-z0-9])([A-Z])/gu, '$1 $2')
          .replace(/([A-Z]+)([A-Z][a-z])/gu, '$1 $2')
          .replace(/[-_]+/gu, ' '),
        240,
      ) || compact(value, 240);
    }} catch (_error) {{
      return compact(value, 240);
    }}
  }};
  const availability = availabilityMatch
    ? (
        availabilitySourceUrl
          ? structuredUriLabel(availabilitySourceUrl)
          : availabilityMatch.value
      )
    : '';
  const rating = firstContent([
    'meta[itemprop="ratingValue"]',
    '[itemprop="ratingValue"]',
    '[data-rating]',
  ]);
  const description = firstContent([
    '[itemprop="description"]',
    'meta[name="description"]',
    'meta[property="og:description"]',
  ]);
  const visibleTextWithoutPrices = (boundary, limit) => {{
    const values = [];
    const walker = document.createTreeWalker(boundary, NodeFilter.SHOW_TEXT);
    while (walker.nextNode()) {{
      const parent = walker.currentNode.parentElement;
      if (!parent || !textNodeIsPainted(walker.currentNode)) continue;
      const priceContainer = parent.closest(priceSelectors);
      if (priceContainer && boundary.contains(priceContainer)) continue;
      const value = compact(walker.currentNode.nodeValue, 600);
      if (value) values.push(value);
    }}
    return compact(values.join(' '), limit);
  }};
  const bullets = [];
  for (const element of Array.from(root.querySelectorAll('li'))) {{
    if (!visible(element)) continue;
    const value = visibleTextWithoutPrices(element, 360);
    if (!value || bullets.includes(value)) continue;
    bullets.push(value);
    if (bullets.length >= 12) break;
  }}
  const details = visibleTextWithoutPrices(root, 2400);
  const record = {{title, url: location.href, ...capturedTimes(root, visible, {{page:true}})}};
  if (priceCandidates.length === 1) {{
    let displayPrice = priceCandidates[0];
    const displayAliases = [...priceAliases];
    if (!priceMarkerIdentity(displayPrice)) {{
      const markedAliasIndex = displayAliases.findIndex(
        (candidate) => Boolean(priceMarkerIdentity(candidate))
      );
      if (markedAliasIndex >= 0) {{
        const structuredAmount = displayPrice;
        displayPrice = displayAliases.splice(markedAliasIndex, 1)[0];
        displayAliases.unshift(structuredAmount);
      }}
    }}
    record.price = displayPrice;
    const displayPriceOwners = Array.from(priceMarkerOwners(displayPrice)).sort();
    if (displayPriceOwners.length) record.price_currency_codes = displayPriceOwners;
    if (displayAliases.length) {{
      record.price_aliases = displayAliases;
      const aliasCurrencyCodes = {{}};
      for (const alias of displayAliases) {{
        const owners = Array.from(priceMarkerOwners(alias)).sort();
        if (owners.length) aliasCurrencyCodes[alias] = owners;
      }}
      if (Object.keys(aliasCurrencyCodes).length) {{
        record.price_alias_currency_codes = aliasCurrencyCodes;
      }}
    }}
  }}
  if (priceCandidates.length > 1) record.price_candidates = priceCandidates;
  if (priceCandidates.length > 1 && hasPriceConflict) record.price_conflict = true;
  if (auditPriceObservations.length) record.price_observations = auditPriceObservations;
  if (availability) record.availability = availability;
  if (availabilitySourceUrl) record.availability_source_url = availabilitySourceUrl;
  if (rating) record.rating = rating;
  if (description) record.description = description;
  if (bullets.length) record.bullets = bullets;
  if (details) record.details = details;
  const anchors = [...(root.matches('a[href]') ? [root] : []), ...root.querySelectorAll('a[href]')]
    .filter(node => visible(node) && ['http:', 'https:'].includes(node.protocol));
  record.links = anchors.slice(0, 200).map(node => ({{
    text: compact(node.innerText || node.getAttribute('aria-label'), 500), url: node.href,
  }}));
  record.link_coverage = {{scope_found: true, observed_count: anchors.length,
    returned_count: record.links.length, truncated: anchors.length > record.links.length}};
  return {{
    ok: Boolean(title && location.href),
    selector: rootSelector || null,
    record_scope: containingCandidate ? 'semantic_record' : 'selected_root',
    page: {{url: location.href, title: document.title}},
    ...(normalizedHeading ? {{observed_text: String(root.innerText || '').trim().slice(0, 2000)}} : {{}}),
    record,
  }};
}})()
"""


def _browser_click_id_script(element_id: str) -> str:
    # A primitive receipt survives document navigation without a second
    # CDP command to serialize an object owned by the previous page.
    return f"""
(() => {{
  {CONTROL_DOM}
  const elementId = {json.dumps(element_id)};
  const el = controlById(elementId);
  if (!el) return JSON.stringify({{ok: false, reason: 'element_not_found', element_id: elementId}});
  if (disabledControl(el) || composedClosest(el, unavailable)) {{
    return JSON.stringify({{ok: false, reason: 'element_disabled', element_id: elementId}});
  }}
  const state = () => ({{text: controlText(el).trim(), value: ({CONTROL_VALUE})(el) ?? '', selected: selectedState(el)}});
  const before = state();
  el.scrollIntoView({{block: 'center', inline: 'center'}});
  if (!focusControl(el, elementId)) return JSON.stringify({{ok:false, reason:'element_not_found', element_id:elementId}});
  if (!pressControl(el, elementId, true)) return JSON.stringify(interruptedControl(elementId, {{pressed:true}}));
  el.dispatchEvent(new MouseEvent('click', {{bubbles:true, composed:true, cancelable:true, view:window}}));
  if (!currentControl(el, elementId)) return JSON.stringify({{ok:true, clicked:true, element_id:elementId, before}});
  const active = activeControl()?.dataset?.nullionEid || '';
  const after = state();
  // Selection may settle asynchronously. Only a change is observable here.
  if (after.selected === before.selected) delete after.selected;
  return JSON.stringify({{ok: true, clicked: true, element_id: elementId, active_element_id: active, before, after}});
}})()
"""


def _browser_type_id_script(element_id: str, text: str, *, clear: bool = True) -> str:
    return f"""
(() => {{
  {CONTROL_DOM}
  const elementId = {json.dumps(element_id)};
  const text = {json.dumps(text)};
  const clear = {json.dumps(bool(clear))};
  const el = controlById(elementId);
  if (!el) return {{ok: false, reason: 'element_not_found', element_id: elementId}};
  if (disabledControl(el) || composedClosest(el, unavailable)) {{
    return {{ok: false, reason: 'element_disabled', element_id: elementId}};
  }}
  const style = window.getComputedStyle(el);
  const rect = el.getBoundingClientRect();
  const visible = style.visibility !== 'hidden' && style.display !== 'none' && rect.width > 0 && rect.height > 0;
  if (!visible) return {{ok: false, reason: 'element_not_visible', element_id: elementId}};
  const tag = el.tagName.toLowerCase();
  const type = (el.getAttribute('type') || '').toLowerCase();
  const editable = el.isContentEditable || tag === 'textarea' || tag === 'select' || (tag === 'input' && type !== 'hidden');
  if (!editable) return {{ok: false, reason: 'element_not_editable', element_id: elementId}};
  el.scrollIntoView({{block: 'center', inline: 'center'}});
  if (!focusControl(el, elementId)) return {{ok:false, reason:'element_not_found', element_id:elementId}};
  const normalize = (value) => String(value || '').replace(/\\s+/g, ' ').trim().toLowerCase();
  const privateField = el.matches({json.dumps(_PRIVATE_CONTROL_SELECTOR)});
  const before = 'value' in el ? String(el.value || '') : String(el.textContent || '');
  if ('value' in el) {{
    const proto = tag === 'textarea' ? HTMLTextAreaElement.prototype : HTMLInputElement.prototype;
    const setter = Object.getOwnPropertyDescriptor(proto, 'value')?.set;
    if (setter) setter.call(el, clear ? text : before + text);
    else el.value = clear ? text : before + text;
  }} else {{
    el.textContent = clear ? text : before + text;
  }}
  if (!dispatchControlEvents(el, elementId, [
    new InputEvent('input', {{bubbles: true, composed: true, inputType: 'insertText', data: text}}),
    new Event('change', {{bubbles: true}})
  ])) return {{ok:true, element_id:elementId, typed:text.length, verified:false, verification:'unverified'}};
  const after = 'value' in el ? String(el.value || '') : String(el.textContent || '');
  const expected = clear ? text : before + text;
  const verified = normalize(after) === normalize(expected);
  return {{
    ok: true,
    element_id: elementId,
    before_value: privateField ? '' : before,
    after_value: privateField ? '' : after,
    typed: text.length,
    verified,
    verification: verified ? 'exact' : after !== before ? 'changed' : 'unverified'
  }};
}})()
"""


def _browser_select_combobox_script(
    *,
    query: str,
    expected_text: str,
    element_id: str | None = None,
    label: str | None = None,
    placeholder: str | None = None,
    name: str | None = None,
) -> str:
    return f"""
(async () => {{
  {CONTROL_DOM}
  const args = {json.dumps({
      "query": query,
      "expectedText": expected_text,
      "elementId": element_id or "",
      "label": label or "",
      "placeholder": placeholder or "",
      "name": name or "",
  })};
  const textOf = (value) => (value || '').replace(/\\s+/g, ' ').trim();
  const exactText = (value) => textOf(value).normalize('NFKC').toLocaleLowerCase();
  const normalize = (value) => textOf(value).toLowerCase()
    .replace(/\\bwest\\b/g, 'w').replace(/\\beast\\b/g, 'e')
    .replace(/\\bnorth\\b/g, 'n').replace(/\\bsouth\\b/g, 's')
    .replace(/[^a-z0-9]+/g, ' ').trim();
  const tokens = (value) => normalize(value).split(/\\s+/).filter(Boolean);
  const expectedTokens = new Set(tokens(args.expectedText || args.query));
  const numericTokens = [...expectedTokens].filter((token) => /\\d/.test(token));
  const wordTokens = [...expectedTokens].filter((token) => !/\\d/.test(token));
  const meaningfulWordTokens = wordTokens.filter((token) => token.length >= 3);
  const compatible = (candidate) => {{
    const candidateTokens = new Set(tokens(candidate));
    const normalizedCandidate = normalize(candidate);
    const normalizedExpected = normalize(args.expectedText || args.query);
    const exactExpected = exactText(args.expectedText || args.query);
    if (!normalizedCandidate || !normalizedExpected) return Boolean(exactExpected)
      && exactText(candidate).includes(exactExpected);
    if (normalizedCandidate.includes(normalizedExpected)) return true;
    if (numericTokens.length && normalizedExpected.includes(normalizedCandidate)) return true;
    if (numericTokens.length) {{
      if (!numericTokens.every((token) => candidateTokens.has(token))) return false;
      return !meaningfulWordTokens.length || meaningfulWordTokens.some((token) => candidateTokens.has(token));
    }}
    if (meaningfulWordTokens.length > 1) return meaningfulWordTokens.every((token) => candidateTokens.has(token));
    if (meaningfulWordTokens.length === 1) return candidateTokens.has(meaningfulWordTokens[0]);
    return wordTokens.length > 0 && wordTokens.every((token) => candidateTokens.has(token));
  }};
  const score = (candidate) => {{
    const candidateTokens = new Set(tokens(candidate));
    let value = 0;
    for (const token of expectedTokens) if (candidateTokens.has(token)) value += /\\d/.test(token) ? 4 : 1;
    return value;
  }};
  const visible = (el) => {{
    const style = window.getComputedStyle(el);
    const rect = el.getBoundingClientRect();
    return style.visibility === 'visible' && style.display !== 'none' && rect.width > 0 && rect.height > 0
      && (!el.checkVisibility || el.checkVisibility({{visibilityProperty:true}}));
  }};
  const opaque = (el) => visible(el) && (!el.checkVisibility
    || el.checkVisibility({{opacityProperty:true, visibilityProperty:true}}));
  {_rendered_native_select_label_script()}
  const disabled = disabledControl;
  const observeUntil = (read, ready, start, timeout) => new Promise(resolve => {{
    let observed;
    const finish = () => {{ observer.disconnect(); clearTimeout(timer); resolve(observed); }};
    const check = () => {{ observed = read(); if (ready(observed)) finish(); }};
    const observer = new MutationObserver(check);
    const timer = setTimeout(finish, timeout);
    observer.observe(el.getRootNode(), {{subtree:true, childList:true, attributes:true, characterData:true}});
    start();
    check();
  }});
  const labelFor = (el) => {{
    const pieces = [el.getAttribute('aria-label'), el.getAttribute('placeholder'), el.getAttribute('name')];
    for (const id of (el.getAttribute('aria-labelledby') || '').split(/\\s+/).filter(Boolean)) {{
      pieces.push(el.getRootNode().getElementById(id)?.textContent);
    }}
    if (el.labels) for (const candidate of el.labels) pieces.push(textOf(candidate.innerText || candidate.textContent));
    const id = el.getAttribute('id');
    if (id) {{
      const label = el.getRootNode().querySelector(`label[for="${{CSS.escape(id)}}"]`);
      if (label) pieces.push(textOf(label.innerText || label.textContent));
    }}
    return exactText(pieces.filter(Boolean).join(' '));
  }};
  const desiredLabel = exactText([args.label, args.placeholder, args.name].filter(Boolean).join(' '));
  const eligible = el => !disabled(el) && !composedClosest(el, privateOrHidden);
  const candidates = () => controlNodes(document, 'select, input, textarea, [role="combobox"], [contenteditable="true"]')
    .filter((el) => opaque(el) && eligible(el));
  let el = args.elementId ? controlById(args.elementId) : null;
  if (el && !eligible(el)) el = null;
  const renderedBefore = el && !opaque(el) ? renderedNativeSelectLabel(el) : '';
  if (el && !renderedBefore && !opaque(el)) el = null;
  if (!el && !args.elementId && desiredLabel) {{
    const matches = candidates().filter((candidate) => {{
      const candidateLabel = labelFor(candidate);
      return candidateLabel && (candidateLabel.includes(desiredLabel) || desiredLabel.includes(candidateLabel));
    }});
    if (matches.length > 1) return {{ok: false, reason: 'ambiguous_combobox'}};
    el = matches[0] || null;
  }}
  if (!el && !args.elementId && !desiredLabel) el = candidates()[0] || null;
  if (!el) return {{ok: false, reason: 'combobox_not_found'}};
  const owner = comboOwner(el);
  if (!el.matches('select,input,textarea,[contenteditable="true"]')) {{
    const editableFields = () => [...new Set([el, ...controlledRoots(owner).roots]
      .flatMap(root => [...root.querySelectorAll('input,textarea,[contenteditable="true"]')]))]
        .filter(field => opaque(field) && eligible(field) && !field.readOnly);
    let fields = editableFields();
    if (!fields.length && owner.getAttribute('role') === 'combobox'
        && owner.getAttribute('aria-expanded') === 'false'
        && !owner.matches('button:not([type="button"]),input[type="submit"],a[href]')) {{
      const wrapperId = controlId(el);
      fields = await observeUntil(editableFields, values => values.length > 0, () => owner.click(), 1500);
      if (!currentControl(el, wrapperId)) return interruptedControl(wrapperId, {{opened:true}});
    }}
    if (fields.length !== 1) return {{ok:false,
      reason:fields.length ? 'ambiguous_combobox_input' : 'combobox_input_unavailable'}};
    el = fields[0];
  }}
  if (el.readOnly) return {{ok:false, reason:'combobox_input_unavailable'}};
  const {{id: fieldId}} = markControl(el);
  const before = renderedBefore || ('value' in el ? String(el.value || '') : textOf(el.textContent));
  el.scrollIntoView({{block: 'center', inline: 'center'}});
  if (el.tagName.toLowerCase() === 'select') {{
    const expected = exactText(args.expectedText || args.query);
    const options = Array.from(el.options).filter(option => !renderedBefore || !option.closest(privateOrHidden));
    const matches = options.filter((option) => exactText(option.value) === expected || exactText(option.textContent) === expected);
    if (matches.length !== 1) return {{
      ok: false, reason: matches.length ? 'ambiguous_option' : 'no_compatible_option',
      element_id: el.dataset.nullionEid, before_value: before,
      options: options.map((option) => textOf(option.textContent)).slice(0, 12)
    }};
    const selected = matches[0];
    if (disabled(selected) || (selected.parentElement?.tagName.toLowerCase() === 'optgroup' && disabled(selected.parentElement))) {{
      return {{ok: false, reason: 'option_disabled', element_id: el.dataset.nullionEid, before_value: before}};
    }}
    if (!selectControlValue(el, fieldId, selected.value))
      return {{ok:true, verified:false, option_activated:true, element_id:fieldId}};
    const committed = selected.selected && el.value === selected.value;
    const selectedLabel = textOf(selected.label || selected.textContent);
    const displayed = renderedBefore ? renderedNativeSelectLabel(el) : '';
    const verified = committed && (!renderedBefore || displayed === selectedLabel);
    return {{
      ok: committed, reason: committed ? undefined : 'selection_not_committed',
      element_id: el.dataset.nullionEid, before_value: before, after_value: renderedBefore ? displayed : el.value,
      selected_text: selectedLabel, verified,
      ...(committed && !verified ? {{option_activated: true}} : {{}}),
      options: options.map((option) => textOf(option.textContent)).slice(0, 12)
    }};
  }}
  const populate = (value) => {{
    if ('value' in el) {{
      const proto = el.tagName.toLowerCase() === 'textarea' ? HTMLTextAreaElement.prototype : HTMLInputElement.prototype;
      const setter = Object.getOwnPropertyDescriptor(proto, 'value')?.set;
      if (setter) setter.call(el, value);
      else el.value = value;
    }} else {{
      el.textContent = value;
    }}
    dispatchControlEvents(el, fieldId, [
      new InputEvent('input', {{bubbles: true, composed: true, inputType: 'insertText', data: value}}),
      new KeyboardEvent('keydown', {{bubbles: true, cancelable: true, key: 'ArrowDown'}}),
      new Event('change', {{bubbles: true}})
    ]);
  }};
  const previouslyVisible = new Set([...el.getRootNode().querySelectorAll(popupSelector)].filter(opaque));
  const readOptions = () => {{
    const controlled = controlledRoots(el, owner);
    const roots = controlled.declared ? controlled.roots
      : [...el.getRootNode().querySelectorAll(popupSelector)].filter(root => owner.contains(root) || !previouslyVisible.has(root));
    const visibleRoots = roots.filter(opaque);
    const available = visibleRoots.filter(root => !visibleRoots.some(other => other !== root && root.contains(other)));
    if (available.length !== 1) return [];
    const root = available[0];
    const visibleOptions = selector => [...root.querySelectorAll(selector)].filter(option => opaque(option) && eligible(option));
    let options = visibleOptions(choiceSelector);
    if (!options.length) options = visibleOptions(popupActions);
    if (!options.length) options = visibleOptions('*').filter(option => ![...option.children].some(opaque));
    return options.slice(0, 100).map(element => {{
      const text = textOf(element.getAttribute('aria-label') || element.innerText || element.textContent);
      return {{text, element, score: score(text), compatible: compatible(text)}};
    }}).filter(option => option.text);
  }};
  const expected = exactText(args.expectedText || args.query);
  const matching = options => {{
    const exact = options.filter(option => exactText(option.text) === expected);
    if (exact.length) return exact;
    const compatibleOptions = options.filter(option => option.compatible);
    const best = Math.max(...compatibleOptions.map(option => option.score));
    return compatibleOptions.filter(option => option.score === best);
  }};
  const queries = [args.query];
  if (args.expectedText && exactText(args.expectedText) !== exactText(args.query)) queries.push(args.expectedText);
  let options = [];
  for (const value of queries) {{
    if (!focusControl(el, fieldId)) return {{ok:false, reason:'combobox_not_found'}};
    options = await observeUntil(() => currentControl(el, fieldId) ? readOptions() : null,
      options => !options || matching(options).length === 1, () => populate(value), 3750);
    if (!options) return interruptedControl(fieldId, {{typed:value.length}});
    if (matching(options).length) break;
  }}
  const matches = matching(options);
  const selected = matches.length === 1 ? matches[0] : null;
  if (!selected) {{
    return {{
      ok: false,
      reason: matches.length ? 'ambiguous_option' : 'no_compatible_option',
      element_id: el.dataset.nullionEid,
      before_value: before,
      query: args.query,
      expected_text: args.expectedText,
      options: options.map((option) => option.text).slice(0, 12)
    }};
  }}
  const typedValue = 'value' in el ? String(el.value || '') : textOf(el.textContent);
  selected.element.scrollIntoView({{block: 'center', inline: 'center'}});
  const optionId = controlId(selected.element);
  if (!pressControl(selected.element, optionId, false) || !currentControl(el, fieldId))
    return interruptedControl(fieldId, {{pressed:true}});
  selected.element.click();
  if (!currentControl(el, fieldId)) return {{ok:true, verified:false, option_activated:true, element_id:fieldId}};
  const after = 'value' in el ? String(el.value || '') : textOf(el.textContent);
  const verified = compatible(after)
    && (after !== typedValue || (currentControl(selected.element, optionId)
        && selected.element.getAttribute('aria-selected') === 'true'));
  return {{
    ok: true,
    element_id: el.dataset.nullionEid,
    before_value: before,
    after_value: after,
    selected_text: selected.text,
    option_activated: true,
    verified,
    options: options.map((option) => option.text).slice(0, 12)
  }};
}})()
"""


def _browser_assert_page_state_script(
    *,
    required: list[str],
    forbidden: list[str],
    selector: str | None = None,
) -> str:
    return f"""
(() => {{
  const args = {json.dumps({"required": required, "forbidden": forbidden, "selector": selector})};
  const textOf = (value) => String(value || '').replace(/\\s+/g, ' ').trim();
  const unicodeText = (value) => textOf(value).normalize('NFKC').toLocaleLowerCase();
  const decimalDigitMap = new Map(
    Array.from({{length: 10}}, (_unused, digit) => [String(digit), String(digit)])
  );
  if (typeof Intl.supportedValuesOf === 'function') {{
    for (const numberingSystem of Intl.supportedValuesOf('numberingSystem')) {{
      try {{
        const formatter = new Intl.NumberFormat('en', {{
          numberingSystem,
          useGrouping: false,
          maximumFractionDigits: 0,
        }});
        for (let digit = 0; digit <= 9; digit += 1) {{
          const rendered = formatter.format(digit).normalize('NFKC');
          const digits = Array.from(rendered).filter((character) => /\\p{{Nd}}/u.test(character));
          if (digits.length === 1) decimalDigitMap.set(digits[0], String(digit));
        }}
      }} catch (_error) {{
        // Ignore numbering systems that this browser cannot format.
      }}
    }}
  }}
  const canonicalDigits = (value) => Array.from(String(value || ''))
    .map((character) => decimalDigitMap.get(character) || character)
    .join('');
  const tokenList = (value) => (
    unicodeText(value).match(/[\\p{{L}}]+|[\\p{{N}}]+/gu) || []
  ).map((token) => canonicalDigits(token));
  const normalize = (value) => tokenList(value).join(' ');
  const tokens = (value) => tokenList(value);
  const assertionPaintAlphaIsZero = (value) => {{
    const normalized = String(value || '').trim().toLocaleLowerCase();
    if (!normalized || normalized === 'none') return false;
    if (normalized === 'transparent') return true;
    if (/(?:rgba|hsla)\\([^)]*[,/]\\s*(?:0(?:\\.0*)?|\\.0+)\\s*\\)$/u.test(normalized)) {{
      return true;
    }}
    return /\\/\\s*(?:0(?:\\.0*)?|\\.0+)(?:%\\s*)?\\)$/u.test(normalized);
  }};
  const assertionPaintValueIsFullyTransparent = (value) => {{
    const normalized = String(value || '').trim().toLocaleLowerCase();
    if (!normalized || normalized === 'none' || normalized === 'transparent') return true;
    const colors = normalized.match(/(?:rgba|hsla|color|oklch|oklab|lab|lch)\\([^)]*\\)/gu) || [];
    return Boolean(colors.length && colors.every(assertionPaintAlphaIsZero));
  }};
  const assertionPaintCssLayers = (value) => {{
    const layers = [];
    let depth = 0;
    let current = '';
    for (const character of String(value || '')) {{
      if (character === '(') depth += 1;
      if (character === ')') depth = Math.max(0, depth - 1);
      if (character === ',' && depth === 0) {{
        layers.push(current.trim());
        current = '';
        continue;
      }}
      current += character;
    }}
    if (current.trim() || !layers.length) layers.push(current.trim());
    return layers.filter(Boolean);
  }};
  const assertionPaintCssTokens = (value) => {{
    const tokens = [];
    let depth = 0;
    let current = '';
    for (const character of String(value || '').trim()) {{
      if (/\\s/u.test(character) && depth === 0) {{
        if (current) tokens.push(current);
        current = '';
        continue;
      }}
      current += character;
      if (character === '(') depth += 1;
      if (character === ')') depth = Math.max(0, depth - 1);
    }}
    if (current) tokens.push(current);
    return tokens;
  }};
  const assertionPaintNumericCssValue = (
    token,
    basis,
    {{autoValue = basis}} = {{}},
  ) => {{
    const normalized = String(token || '').trim().toLocaleLowerCase();
    if (normalized === 'auto') return autoValue;
    const calcMatch = normalized.match(
      /^calc\\(\\s*([+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+))%\\s*([+-])\\s*([0-9]+(?:\\.[0-9]*)?|\\.[0-9]+)px\\s*\\)$/u
    );
    if (calcMatch) {{
      return (
        basis * Number(calcMatch[1]) / 100
        + Number(calcMatch[3]) * (calcMatch[2] === '-' ? -1 : 1)
      );
    }}
    const match = normalized.match(
      /^([+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+))(px|%)?$/u
    );
    if (!match) return Number.NaN;
    const amount = Number(match[1]);
    if (!match[2] && amount !== 0) return Number.NaN;
    return match[2] === '%' ? basis * amount / 100 : amount;
  }};
  const assertionPaintImageSize = (value, rect) => {{
    const tokens = assertionPaintCssTokens(value || 'auto');
    if (!tokens.length) return null;
    if (tokens.length === 1 && /^(?:cover|contain)$/u.test(tokens[0])) {{
      return [rect.width, rect.height];
    }}
    const width = assertionPaintNumericCssValue(tokens[0], rect.width);
    const height = assertionPaintNumericCssValue(tokens[1] || 'auto', rect.height);
    if (![width, height].every(Number.isFinite)) return null;
    return [width, height];
  }};
  const assertionPaintPositionComponent = (token) => {{
    const normalized = String(token || '').trim().toLocaleLowerCase();
    if (normalized === 'center') return {{percent: 0.5, pixels: 0}};
    if (normalized === 'left' || normalized === 'top') return {{percent: 0, pixels: 0}};
    if (normalized === 'right' || normalized === 'bottom') return {{percent: 1, pixels: 0}};
    const calcMatch = normalized.match(
      /^calc\\(\\s*([+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+))%\\s*([+-])\\s*([0-9]+(?:\\.[0-9]*)?|\\.[0-9]+)px\\s*\\)$/u
    );
    if (calcMatch) {{
      return {{
        percent: Number(calcMatch[1]) / 100,
        pixels: Number(calcMatch[3]) * (calcMatch[2] === '-' ? -1 : 1),
      }};
    }}
    const match = normalized.match(
      /^([+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+))(px|%)?$/u
    );
    if (!match) return null;
    const amount = Number(match[1]);
    if (!match[2] && amount !== 0) return null;
    return match[2] === '%'
      ? {{percent: amount / 100, pixels: 0}}
      : {{percent: 0, pixels: amount}};
  }};
  const assertionPaintEdgePositionComponent = (edge, distance) => {{
    const anchor = assertionPaintPositionComponent(edge);
    const offset = assertionPaintNumericCssValue(
      distance,
      0,
      {{autoValue: Number.NaN}},
    );
    if (!anchor || !Number.isFinite(offset)) return null;
    const reverse = edge === 'right' || edge === 'bottom';
    return {{percent: anchor.percent, pixels: reverse ? -offset : offset}};
  }};
  const assertionPaintBackgroundPosition = (value) => {{
    const tokens = assertionPaintCssTokens(value || '0% 0%');
    if (
      tokens.length >= 4
      && /^(?:left|right)$/u.test(tokens[0])
      && /^(?:top|bottom)$/u.test(tokens[2])
    ) {{
      return [
        assertionPaintEdgePositionComponent(tokens[0], tokens[1]),
        assertionPaintEdgePositionComponent(tokens[2], tokens[3]),
      ];
    }}
    if (tokens.length === 1) {{
      if (/^(?:top|bottom)$/u.test(tokens[0])) {{
        return [
          assertionPaintPositionComponent('center'),
          assertionPaintPositionComponent(tokens[0]),
        ];
      }}
      return [
        assertionPaintPositionComponent(tokens[0]),
        assertionPaintPositionComponent('center'),
      ];
    }}
    return [
      assertionPaintPositionComponent(tokens[0] || '0%'),
      assertionPaintPositionComponent(tokens[1] || '0%'),
    ];
  }};
  const assertionPaintRepeatedAxes = (value) => {{
    const tokens = assertionPaintCssTokens(value || 'repeat').map(
      (token) => token.toLocaleLowerCase()
    );
    if (tokens[0] === 'repeat-x') return [true, false];
    if (tokens[0] === 'repeat-y') return [false, true];
    const repeats = (token) => token !== 'no-repeat';
    return [repeats(tokens[0] || 'repeat'), repeats(tokens[1] || tokens[0] || 'repeat')];
  }};
  const assertionPaintLayerGeometryCanPaint = (size, position, repeat, rect) => {{
    const container = [rect.width, rect.height];
    const imageSize = assertionPaintImageSize(size, rect);
    const offsets = assertionPaintBackgroundPosition(position);
    const repeats = assertionPaintRepeatedAxes(repeat);
    if (
      !imageSize
      || offsets.some((offset) => !offset)
      || container.some((dimension) => !(dimension > 0))
    ) return false;
    return imageSize.every((dimension, axis) => {{
      if (!(dimension > 0)) return false;
      if (repeats[axis]) return true;
      const offset = (
        (container[axis] - dimension) * offsets[axis].percent
        + offsets[axis].pixels
      );
      return offset < container[axis] && offset + dimension > 0;
    }});
  }};
  const assertionFilterSuppressesPaint = (value) => Array.from(
    String(value || '').matchAll(/opacity\\(\\s*([0-9.]+)\\s*(%)?\\s*\\)/giu)
  ).some((match) => Number(match[1]) <= 0);
  const assertionMaskSuppressesPaint = (image, size, position, repeat, rect) => {{
    const imageLayers = assertionPaintCssLayers(image);
    if (!imageLayers.length || imageLayers.every((layer) => layer === 'none')) return false;
    const sizeLayers = assertionPaintCssLayers(size || 'auto');
    const positionLayers = assertionPaintCssLayers(position || '0% 0%');
    const repeatLayers = assertionPaintCssLayers(repeat || 'repeat');
    const layerValue = (layers, index, fallback) => (
      layers.length ? layers[index % layers.length] : fallback
    );
    return imageLayers.every((layer, index) => (
      layer === 'none'
      || assertionPaintValueIsFullyTransparent(layer)
      || !assertionPaintLayerGeometryCanPaint(
        layerValue(sizeLayers, index, 'auto'),
        layerValue(positionLayers, index, '0% 0%'),
        layerValue(repeatLayers, index, 'repeat'),
        rect,
      )
    ));
  }};
  const assertionCssInsetValue = (token, basis) => {{
    const match = String(token || '').match(/^(-?[0-9.]+)(%|px)?$/u);
    if (!match) return Number.NaN;
    return match[2] === '%' ? Number(match[1]) * basis / 100 : Number(match[1]);
  }};
  const assertionClipPathSuppressesPaint = (value, rect) => {{
    const normalized = String(value || '').trim();
    const inset = normalized.match(/^inset\\(([^)]*)\\)/iu);
    if (inset) {{
      const parts = inset[1].trim().split(/\\s+/u).filter(Boolean);
      if (!parts.length || parts.some((part) => part.includes('round'))) return false;
      const sides = parts.length === 1
        ? [parts[0], parts[0], parts[0], parts[0]]
        : parts.length === 2
          ? [parts[0], parts[1], parts[0], parts[1]]
          : parts.length === 3
            ? [parts[0], parts[1], parts[2], parts[1]]
            : parts.slice(0, 4);
      const top = assertionCssInsetValue(sides[0], rect.height);
      const right = assertionCssInsetValue(sides[1], rect.width);
      const bottom = assertionCssInsetValue(sides[2], rect.height);
      const left = assertionCssInsetValue(sides[3], rect.width);
      return [top, right, bottom, left].every(Number.isFinite)
        && (top + bottom >= rect.height || left + right >= rect.width);
    }}
    const radial = normalized.match(/^(?:circle|ellipse)\\(\\s*([^\\s,)]+)/iu);
    if (radial) {{
      const radius = assertionCssInsetValue(radial[1], Math.min(rect.width, rect.height));
      if (Number.isFinite(radius) && radius <= 0) return true;
    }}
    const polygon = normalized.match(/^polygon\\((.*)\\)$/iu);
    if (polygon) {{
      const points = polygon[1].split(',').map((point) => {{
        const coordinates = point.trim().split(/\\s+/u);
        return [
          assertionCssInsetValue(coordinates[0], rect.width),
          assertionCssInsetValue(coordinates[1], rect.height),
        ];
      }}).filter((point) => point.every(Number.isFinite));
      if (points.length >= 3) {{
        const twiceArea = Math.abs(points.reduce((area, point, index) => {{
          const next = points[(index + 1) % points.length];
          return area + point[0] * next[1] - next[0] * point[1];
        }}, 0));
        if (twiceArea <= 1e-7) return true;
      }}
    }}
    const path = normalized.match(
      /^path\\(\\s*(?:(?:evenodd|nonzero)\\s*,\\s*)?["']([^"']*)["']\\s*\\)$/iu
    );
    if (path) {{
      const commands = path[1].match(/[a-z]/giu) || [];
      if (
        !commands.length
        || commands.every((command) => command.toLocaleLowerCase() === 'm')
      ) return true;
    }}
    return false;
  }};
  const assertionLegacyClipSuppressesPaint = (value) => {{
    const normalized = String(value || '').trim();
    if (!normalized || normalized === 'auto') return false;
    const numbers = normalized.match(/-?[0-9.]+/g) || [];
    if (numbers.length < 4) return false;
    const [top, right, bottom, left] = numbers.slice(0, 4).map(Number);
    return bottom <= top || right <= left;
  }};
  const assertionTransformSuppressesPaint = (value) => {{
    const normalized = String(value || '').trim();
    if (!normalized || normalized === 'none') return false;
    try {{
      const matrix = new DOMMatrixReadOnly(normalized);
      return Math.hypot(matrix.m11, matrix.m12, matrix.m13) <= 1e-7
        || Math.hypot(matrix.m21, matrix.m22, matrix.m23) <= 1e-7;
    }} catch (_error) {{
      return false;
    }}
  }};
  const assertionStyleSuppressesPaint = (element, style) => {{
    const rect = element.getBoundingClientRect();
    return assertionFilterSuppressesPaint(style.filter)
      || assertionMaskSuppressesPaint(
        style.maskImage,
        style.maskSize,
        style.maskPosition,
        style.maskRepeat,
        rect,
      )
      || assertionMaskSuppressesPaint(
        style.webkitMaskImage,
        style.webkitMaskSize,
        style.webkitMaskPosition,
        style.webkitMaskRepeat,
        rect,
      )
      || assertionTransformSuppressesPaint(style.transform)
      || assertionClipPathSuppressesPaint(style.clipPath, rect)
      || assertionLegacyClipSuppressesPaint(style.clip);
  }};
  const assertionPaintVisible = (el) => {{
    const elementRect = el.getBoundingClientRect();
    let clippedLeft = elementRect.left;
    let clippedRight = elementRect.right;
    let clippedTop = elementRect.top;
    let clippedBottom = elementRect.bottom;
    let current = el;
    while (current && current.nodeType === Node.ELEMENT_NODE) {{
      const style = window.getComputedStyle(current);
      if (
        style.visibility === 'hidden'
        || style.display === 'none'
        || style.contentVisibility === 'hidden'
        || Number.parseFloat(style.opacity) === 0
        || assertionStyleSuppressesPaint(current, style)
      ) return false;
      const currentRect = current.getBoundingClientRect();
      if (
        style.position === 'fixed'
        && (
          currentRect.right <= 0
          || currentRect.left >= window.innerWidth
          || currentRect.bottom <= 0
          || currentRect.top >= window.innerHeight
        )
      ) return false;
      const clipsX = /^(?:hidden|clip)$/u.test(style.overflowX);
      const clipsY = /^(?:hidden|clip)$/u.test(style.overflowY);
      if (clipsX) {{
        clippedLeft = Math.max(clippedLeft, currentRect.left);
        clippedRight = Math.min(clippedRight, currentRect.right);
      }}
      if (clipsY) {{
        clippedTop = Math.max(clippedTop, currentRect.top);
        clippedBottom = Math.min(clippedBottom, currentRect.bottom);
      }}
      if (clippedRight <= clippedLeft || clippedBottom <= clippedTop) return false;
      if (
        (clipsX || clipsY)
        && currentRect.width <= 1
        && currentRect.height <= 1
      ) return false;
      if (
        typeof current.checkVisibility === 'function'
        && !current.checkVisibility({{
          checkOpacity: true,
          checkVisibilityCSS: true,
          contentVisibilityAuto: true,
        }})
      ) return false;
      current = current.parentElement;
    }}
    const rect = elementRect;
    return rect.width > 0
      && rect.height > 0
      && rect.right + window.scrollX > 0
      && rect.bottom + window.scrollY > 0;
  }};
  const visible = (el) => {{
    let current = el;
    while (current && current.nodeType === Node.ELEMENT_NODE) {{
      if (current.getAttribute('aria-hidden') === 'true') return false;
      current = current.parentElement;
    }}
    return assertionPaintVisible(el);
  }};
  const assertionTextNodeIsPainted = (node) => {{
    const parent = node && node.parentElement;
    if (!parent || !assertionPaintVisible(parent) || !String(node.nodeValue || '').trim()) return false;
    const style = window.getComputedStyle(parent);
    const shadow = String(style.textShadow || '').trim();
    const strokeWidth = Number.parseFloat(style.webkitTextStrokeWidth || '0');
    const shadowPaints = shadow !== 'none'
      && !assertionPaintValueIsFullyTransparent(shadow);
    const strokePaints = strokeWidth > 0
      && !assertionPaintValueIsFullyTransparent(style.webkitTextStrokeColor);
    const cssLayers = (value) => {{
      const layers = [];
      let depth = 0;
      let current = '';
      for (const character of String(value || '')) {{
        if (character === '(') depth += 1;
        if (character === ')') depth = Math.max(0, depth - 1);
        if (character === ',' && depth === 0) {{
          layers.push(current.trim());
          current = '';
          continue;
        }}
        current += character;
      }}
      if (current.trim() || !layers.length) layers.push(current.trim());
      return layers.filter(Boolean);
    }};
    const clipLayers = cssLayers(
      style.webkitBackgroundClip || style.backgroundClip
    );
    const cssTokens = (value) => {{
      const tokens = [];
      let depth = 0;
      let current = '';
      for (const character of String(value || '').trim()) {{
        if (/\\s/u.test(character) && depth === 0) {{
          if (current) tokens.push(current);
          current = '';
          continue;
        }}
        current += character;
        if (character === '(') depth += 1;
        if (character === ')') depth = Math.max(0, depth - 1);
      }}
      if (current) tokens.push(current);
      return tokens;
    }};
    const numericCssValue = (token, basis, {{autoValue = basis}} = {{}}) => {{
      const normalized = String(token || '').trim().toLocaleLowerCase();
      if (normalized === 'auto') return autoValue;
      const calcMatch = normalized.match(
        /^calc\\(\\s*([+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+))%\\s*([+-])\\s*([0-9]+(?:\\.[0-9]*)?|\\.[0-9]+)px\\s*\\)$/u
      );
      if (calcMatch) {{
        return (
          basis * Number(calcMatch[1]) / 100
          + Number(calcMatch[3]) * (calcMatch[2] === '-' ? -1 : 1)
        );
      }}
      const match = normalized.match(
        /^([+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+))(px|%)?$/u
      );
      if (!match) return Number.NaN;
      const amount = Number(match[1]);
      if (!match[2] && amount !== 0) return Number.NaN;
      return match[2] === '%' ? basis * amount / 100 : amount;
    }};
    const backgroundImageSize = (value, rect) => {{
      const tokens = cssTokens(value || 'auto');
      if (!tokens.length) return null;
      if (tokens.length === 1 && /^(?:cover|contain)$/u.test(tokens[0])) {{
        return [rect.width, rect.height];
      }}
      const width = numericCssValue(tokens[0], rect.width);
      const height = numericCssValue(tokens[1] || 'auto', rect.height);
      if (![width, height].every(Number.isFinite)) return null;
      return [width, height];
    }};
    const positionComponent = (token, axis) => {{
      const normalized = String(token || '').trim().toLocaleLowerCase();
      if (normalized === 'center') return {{percent: 0.5, pixels: 0}};
      if (normalized === 'left' || normalized === 'top') {{
        return {{percent: 0, pixels: 0}};
      }}
      if (normalized === 'right' || normalized === 'bottom') {{
        return {{percent: 1, pixels: 0}};
      }}
      const calcMatch = normalized.match(
        /^calc\\(\\s*([+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+))%\\s*([+-])\\s*([0-9]+(?:\\.[0-9]*)?|\\.[0-9]+)px\\s*\\)$/u
      );
      if (calcMatch) {{
        return {{
          percent: Number(calcMatch[1]) / 100,
          pixels: Number(calcMatch[3]) * (calcMatch[2] === '-' ? -1 : 1),
        }};
      }}
      const match = normalized.match(
        /^([+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+))(px|%)?$/u
      );
      if (!match) return null;
      const amount = Number(match[1]);
      if (!match[2] && amount !== 0) return null;
      return match[2] === '%'
        ? {{percent: amount / 100, pixels: 0}}
        : {{percent: 0, pixels: amount}};
    }};
    const edgePositionComponent = (edge, distance, axis) => {{
      const anchor = positionComponent(edge, axis);
      const offset = numericCssValue(distance, 0, {{autoValue: Number.NaN}});
      if (!anchor || !Number.isFinite(offset)) return null;
      const reverse = edge === 'right' || edge === 'bottom';
      return {{percent: anchor.percent, pixels: reverse ? -offset : offset}};
    }};
    const backgroundPosition = (value) => {{
      const tokens = cssTokens(value || '0% 0%');
      if (
        tokens.length >= 4
        && /^(?:left|right)$/u.test(tokens[0])
        && /^(?:top|bottom)$/u.test(tokens[2])
      ) {{
        return [
          edgePositionComponent(tokens[0], tokens[1], 'x'),
          edgePositionComponent(tokens[2], tokens[3], 'y'),
        ];
      }}
      if (tokens.length === 1) {{
        if (/^(?:top|bottom)$/u.test(tokens[0])) {{
          return [positionComponent('center', 'x'), positionComponent(tokens[0], 'y')];
        }}
        return [positionComponent(tokens[0], 'x'), positionComponent('center', 'y')];
      }}
      return [
        positionComponent(tokens[0] || '0%', 'x'),
        positionComponent(tokens[1] || '0%', 'y'),
      ];
    }};
    const repeatedAxes = (value) => {{
      const tokens = cssTokens(value || 'repeat').map((token) => token.toLocaleLowerCase());
      if (tokens[0] === 'repeat-x') return [true, false];
      if (tokens[0] === 'repeat-y') return [false, true];
      const repeats = (token) => token !== 'no-repeat';
      return [repeats(tokens[0] || 'repeat'), repeats(tokens[1] || tokens[0] || 'repeat')];
    }};
    const backgroundLayerCanPaint = (size, position, repeat, rect) => {{
      const container = [rect.width, rect.height];
      const imageSize = backgroundImageSize(size, rect);
      const offsets = backgroundPosition(position);
      const repeats = repeatedAxes(repeat);
      if (
        !imageSize
        || offsets.some((offset) => !offset)
        || container.some((dimension) => !(dimension > 0))
      ) return false;
      return imageSize.every((dimension, axis) => {{
        if (!(dimension > 0)) return false;
        if (repeats[axis]) return true;
        const offset = (
          (container[axis] - dimension) * offsets[axis].percent
          + offsets[axis].pixels
        );
        return offset < container[axis] && offset + dimension > 0;
      }});
    }};
    const imageLayers = cssLayers(style.backgroundImage);
    const sizeLayers = cssLayers(style.backgroundSize || 'auto');
    const positionLayers = cssLayers(style.backgroundPosition || '0% 0%');
    const repeatLayers = cssLayers(style.backgroundRepeat || 'repeat');
    const parentRect = parent.getBoundingClientRect();
    const layerValue = (layers, index, fallback) => (
      layers.length ? layers[index % layers.length] : fallback
    );
    const backgroundImagePaints = imageLayers.some((image, index) => (
      layerValue(clipLayers, index, '').toLocaleLowerCase() === 'text'
      && !assertionPaintValueIsFullyTransparent(image)
      && backgroundLayerCanPaint(
        layerValue(sizeLayers, index, 'auto'),
        layerValue(positionLayers, index, '0% 0%'),
        layerValue(repeatLayers, index, 'repeat'),
        parentRect,
      )
    ));
    const colorClip = layerValue(
      clipLayers,
      Math.max(0, imageLayers.length - 1),
      '',
    ).toLocaleLowerCase();
    const backgroundPaints = backgroundImagePaints || (
      colorClip === 'text'
      && !assertionPaintValueIsFullyTransparent(style.backgroundColor)
    );
    const textFillIsTransparent = Boolean(
      style.webkitTextFillColor
      && assertionPaintAlphaIsZero(style.webkitTextFillColor)
    );
    if (
      (assertionPaintAlphaIsZero(style.color) || textFillIsTransparent)
      && !shadowPaints
      && !strokePaints
      && !backgroundPaints
    ) return false;
    const range = document.createRange();
    range.selectNodeContents(node);
    return Array.from(range.getClientRects()).some((rect) => (
      rect.width > 0
      && rect.height > 0
      && rect.right + window.scrollX > 0
      && rect.bottom + window.scrollY > 0
    ));
  }};
  const visibleText = (el) => {{
    const parts = [];
    const walker = document.createTreeWalker(el, NodeFilter.SHOW_TEXT);
    let node = walker.nextNode();
    while (node) {{
      if (assertionTextNodeIsPainted(node)) parts.push(node.nodeValue || '');
      node = walker.nextNode();
    }}
    return textOf(parts.join(' '));
  }};
  const labelFor = (el) => {{
    const pieces = [el.getAttribute('aria-label'), el.getAttribute('placeholder'), el.getAttribute('name'), el.getAttribute('title')];
    if (el.labels) for (const label of el.labels) pieces.push(visibleText(label));
    const id = el.getAttribute('id');
    if (id) {{
      const label = document.querySelector(`label[for="${{CSS.escape(id)}}"]`);
      if (label) pieces.push(visibleText(label));
    }}
    const labelledBy = el.getAttribute('aria-labelledby');
    if (labelledBy) {{
      for (const labelId of labelledBy.split(/\\s+/)) {{
        const label = document.getElementById(labelId);
        if (label) pieces.push(visibleText(label));
      }}
    }}
    const seen = new Set();
    return textOf(pieces.filter(Boolean).map((piece) => textOf(piece)).filter((piece) => {{
      const key = normalize(piece);
      if (!key || seen.has(key)) return false;
      seen.add(key);
      return true;
    }}).join(' '));
  }};
  let scopeRoot = document.body;
  if (args.selector) {{
    try {{
      scopeRoot = document.querySelector(args.selector);
    }} catch (error) {{
      return {{
        ok: false,
        reason: 'invalid_scope_selector',
        selector: args.selector,
        error: String(error && error.message ? error.message : error),
        url: location.href,
        title: document.title
      }};
    }}
  }}
  if (!scopeRoot) {{
    return {{
      ok: false,
      reason: 'scope_not_found',
      selector: args.selector,
      url: location.href,
      title: document.title
    }};
  }}
  const rawCandidates = [];
  if (!args.selector) rawCandidates.push(textOf(document.title));
  rawCandidates.push(visibleText(scopeRoot));
  const scopedNodes = [
    scopeRoot,
    ...Array.from(scopeRoot.querySelectorAll('main, section, article, p, span, div, input, textarea, select, button, a, [role], [contenteditable="true"]'))
  ];
  for (const el of scopedNodes) {{
    if (el !== scopeRoot && !visible(el)) continue;
    const pieces = [];
    if (el === scopeRoot) {{
      pieces.push(visibleText(el));
    }} else {{
      const label = labelFor(el);
      const text = visibleText(el);
      const value = 'value' in el ? textOf(el.value) : '';
      if (label && value) pieces.push(`${{label}} ${{value}}`);
      if (label && text) pieces.push(`${{label}} ${{text}}`);
      if (value) pieces.push(value);
      if (text) pieces.push(text);
      if (el.tagName.toLowerCase() === 'select') {{
        const selected = el.selectedOptions && el.selectedOptions[0]
          ? visibleText(el.selectedOptions[0])
          : '';
        if (selected) pieces.push(selected);
      }}
    }}
    for (const piece of pieces) if (piece) rawCandidates.push(piece);
  }}
  const seen = new Set();
  const candidates = rawCandidates
    .map((candidate) => textOf(candidate))
    .filter(Boolean)
    .filter((candidate) => {{
      const key = normalize(candidate);
      if (!key || seen.has(key)) return false;
      seen.add(key);
      return true;
    }})
    .sort((a, b) => normalize(a).length - normalize(b).length);
  const amountPattern = '\\\\p{{Nd}}(?:[\\\\p{{Nd}}\\\\s.,\\'’٬٫]*\\\\p{{Nd}})?';
  const amountIdentity = (value) => {{
    const identity = Array.from(String(value || ''))
      .map((character) => decimalDigitMap.get(character) || character)
      .join('')
      .replace(/[\\s,\\'’٬]/g, '')
      .replace(/٫/g, '.');
    if ((identity.match(/\\./g) || []).length === 1) {{
      const [rawWhole, rawFraction] = identity.split('.');
      const whole = rawWhole.replace(/^0+/, '') || '0';
      const fraction = rawFraction.replace(/0+$/, '');
      return fraction ? whole + '.' + fraction : whole;
    }}
    return identity.replace(/^0+/, '') || '0';
  }};
  const markerIdentity = (value) => String(value || '')
    .normalize('NFKC')
    .toLocaleLowerCase()
    .replace(/[\\s\\p{{Cf}}\\p{{P}}]+/gu, '');
  const assertionCurrencyCodes = new Set(
    typeof Intl.supportedValuesOf === 'function'
      ? Intl.supportedValuesOf('currency').map((value) => String(value).toUpperCase())
      : []
  );
  const assertionValidLocaleTag = (value) => {{
    const locale = String(value || '').trim();
    if (!locale) return '';
    try {{
      return new Intl.Locale(locale).toString();
    }} catch (_error) {{
      return '';
    }}
  }};
  const assertionDeclaredPageLocale = assertionValidLocaleTag(
    document.documentElement && document.documentElement.lang
  );
  const assertionPageLocales = assertionDeclaredPageLocale
    ? [assertionDeclaredPageLocale]
    : Array.from(new Set([
      ...(Array.isArray(navigator.languages) ? navigator.languages : []),
      navigator.language,
    ].map(assertionValidLocaleTag).filter(Boolean)));
  const assertionRegionCurrencies = (() => {{
    const codes = new Set();
    for (const locale of assertionPageLocales) {{
      try {{
        const region = new Intl.Locale(locale).maximize().region;
        if (!region) continue;
        for (const code of assertionCurrencyCodes) {{
          if (code.startsWith(region)) codes.add(code);
        }}
      }} catch (_error) {{
        // Ignore invalid or unsupported page locale tags.
      }}
    }}
    return codes;
  }})();
  const assertionCurrencySymbolCache = new Map();
  const assertionCurrencyLocales = (code) => {{
    const locales = new Set(assertionPageLocales);
    try {{
      locales.add(
        new Intl.Locale('und-' + String(code || '').slice(0, 2))
          .maximize()
          .toString()
      );
    }} catch (_error) {{
      // Some non-geographic currency codes do not imply a usable locale.
    }}
    if (!locales.size) locales.add(undefined);
    return locales;
  }};
  const runtimeCurrencyMarkers = (code) => {{
    if (assertionCurrencySymbolCache.has(code)) {{
      return assertionCurrencySymbolCache.get(code);
    }}
    const markers = new Set([markerIdentity(code)]);
    if (assertionCurrencyCodes.has(code)) {{
      for (const locale of assertionCurrencyLocales(code)) {{
        for (const currencyDisplay of ['symbol', 'narrowSymbol']) {{
          try {{
            const part = new Intl.NumberFormat(locale, {{
              style: 'currency', currency: code, currencyDisplay,
            }}).formatToParts(1).find((candidate) => candidate.type === 'currency');
            if (!part || !part.value) continue;
            const marker = markerIdentity(part.value);
            if (marker) markers.add(marker);
            if (/\\p{{Sc}}/u.test(part.value)) {{
              markers.add(markerIdentity(code.slice(0, 2) + part.value));
            }}
          }} catch (_error) {{
            // Ignore unsupported locale/currency combinations.
          }}
        }}
      }}
    }}
    assertionCurrencySymbolCache.set(code, markers);
    return markers;
  }};
  const assertionLocalizedOwnerCache = new Map();
  let assertionLocalizedOwnersIndexed = false;
  const localizedCurrencyMarkerOwners = (targetMarker) => {{
    if (assertionLocalizedOwnersIndexed) return assertionLocalizedOwnerCache.get(targetMarker) || new Set();
    assertionLocalizedOwnersIndexed = true;
    for (const code of assertionCurrencyCodes) {{
      for (const locale of assertionCurrencyLocales(code)) {{
        for (const currencyDisplay of ['symbol', 'narrowSymbol', 'name']) {{
          try {{
            const part = new Intl.NumberFormat(locale, {{
              style: 'currency', currency: code, currencyDisplay,
            }}).formatToParts(1).find((candidate) => candidate.type === 'currency');
            if (!part || !part.value) continue;
            const candidates = new Set([markerIdentity(part.value)]);
            if (/\\p{{Sc}}/u.test(part.value)) {{
              candidates.add(markerIdentity(code.slice(0, 2) + part.value));
            }}
            const letterRuns = part.value.match(/\\p{{L}}+/gu) || [];
            const terminalRun = letterRuns[letterRuns.length - 1] || '';
            const characters = Array.from(terminalRun);
            if (characters.some((character) => character.codePointAt(0) > 127)) {{
              for (let length = 3; length <= Math.min(4, characters.length); length += 1) {{
                candidates.add(markerIdentity(characters.slice(0, length).join('')));
              }}
            }}
            if (/[\\p{{Script=Han}}\\p{{Script=Hangul}}]/u.test(terminalRun)) {{
              candidates.add(markerIdentity(terminalRun));
            }}
            if (/\\p{{Script=Han}}/u.test(terminalRun) && characters.length > 1) {{
              candidates.add(markerIdentity(characters[characters.length - 1]));
            }}
            for (const marker of candidates) {{
              if (!assertionLocalizedOwnerCache.has(marker)) assertionLocalizedOwnerCache.set(marker, new Set());
              assertionLocalizedOwnerCache.get(marker).add(code);
            }}
          }} catch (_error) {{
            // Ignore unsupported locale/currency combinations.
          }}
        }}
      }}
    }}
    return assertionLocalizedOwnerCache.get(targetMarker) || new Set();
  }};
  const currencyMarkersCompatible = (leftMarker, rightMarker) => {{
    if (leftMarker === rightMarker) return true;
    const leftIsCode = /^[a-z]{{3}}$/u.test(leftMarker);
    const rightIsCode = /^[a-z]{{3}}$/u.test(rightMarker);
    const codeMarker = leftIsCode ? leftMarker : (rightIsCode ? rightMarker : '');
    const localizedMarker = leftIsCode ? rightMarker : (rightIsCode ? leftMarker : '');
    if (!codeMarker || !localizedMarker) return false;
    const code = codeMarker.toUpperCase();
    const prefixedSymbol = localizedMarker.match(/^([a-z]{{1,2}})(\\p{{Sc}})$/u);
    if (prefixedSymbol && !codeMarker.startsWith(prefixedSymbol[1])) return false;
    if (runtimeCurrencyMarkers(code).has(localizedMarker)) return true;
    const owners = localizedCurrencyMarkerOwners(localizedMarker);
    if (owners.size === 1 && owners.has(code)) return true;
    return Boolean(
      /\\p{{L}}/u.test(localizedMarker)
      && !/\\p{{Sc}}/u.test(localizedMarker)
      && owners.size > 1
      && assertionRegionCurrencies.has(code)
    );
  }};
  const semanticIdentityCache = new Map();
  const semanticIdentities = (value) => {{
    const raw = unicodeText(value);
    if (semanticIdentityCache.has(raw)) return semanticIdentityCache.get(raw);
    const percents = new Set();
    const markers = new Set();
    const percentAfter = new RegExp('(' + amountPattern + ')\\\\s*[%٪]', 'gu');
    const percentBefore = new RegExp('[%٪]\\\\s*(' + amountPattern + ')', 'gu');
    for (const pattern of [percentAfter, percentBefore]) {{
      for (const match of raw.matchAll(pattern)) percents.add(amountIdentity(match[1]));
    }}
    const markerIsSemantic = (marker) => Boolean(
      marker
      && (
        /^(?:(?:\\p{{L}}{{1,2}})?\\p{{Sc}}|\\p{{Sc}}(?:\\p{{L}}{{1,2}})?)$/u.test(marker)
        || (
          /^[a-z]{{3}}$/u.test(marker)
          && assertionCurrencyCodes.has(marker.toUpperCase())
        )
        || localizedCurrencyMarkerOwners(marker).size
      )
    );
    const adjacentCurrencyMarker = (segment, fromEnd) => {{
      const characters = Array.from(segment);
      const limit = Math.min(24, characters.length);
      const candidates = [];
      for (let length = 1; length <= limit; length += 1) {{
        const rawMarker = fromEnd
          ? characters.slice(characters.length - length).join('')
          : characters.slice(0, length).join('');
        const marker = markerIdentity(rawMarker);
        const boundaryCharacter = fromEnd
          ? characters[characters.length - length - 1]
          : characters[length];
        if (
          markerIsSemantic(marker)
          && !(
            /[a-z]/u.test(marker)
            && boundaryCharacter
            && /[\\p{{L}}\\p{{N}}]/u.test(boundaryCharacter)
          )
        ) {{
          candidates.push({{marker, length}});
        }}
      }}
      candidates.sort((left, right) => right.length - left.length);
      return candidates.length ? candidates[0].marker : '';
    }};
    for (const match of raw.matchAll(new RegExp(amountPattern, 'gu'))) {{
      const amount = amountIdentity(match[0]);
      if (!amount) continue;
      const start = Number(match.index || 0);
      const end = start + match[0].length;
      const beforeMarker = adjacentCurrencyMarker(raw.slice(0, start), true);
      const afterMarker = adjacentCurrencyMarker(raw.slice(end), false);
      if (beforeMarker) markers.add(beforeMarker + ':' + amount);
      if (afterMarker) markers.add(afterMarker + ':' + amount);
    }}
    const result = {{percents, markers}};
    semanticIdentityCache.set(raw, result);
    return result;
  }};
  const semanticCompatible = (expected, candidate) => {{
    const wanted = semanticIdentities(expected);
    const found = semanticIdentities(candidate);
    return [...wanted.percents].every((identity) => found.percents.has(identity))
      && [...wanted.markers].every((identity) => {{
        if (found.markers.has(identity)) return true;
        const separator = identity.lastIndexOf(':');
        if (separator < 0) return false;
        const wantedMarker = identity.slice(0, separator);
        const wantedAmount = identity.slice(separator + 1);
        return [...found.markers].some((candidateIdentity) => {{
          const candidateSeparator = candidateIdentity.lastIndexOf(':');
          if (candidateSeparator < 0) return false;
          const candidateMarker = candidateIdentity.slice(0, candidateSeparator);
          const candidateAmount = candidateIdentity.slice(candidateSeparator + 1);
          return candidateAmount === wantedAmount
            && currencyMarkersCompatible(wantedMarker, candidateMarker);
        }});
      }});
  }};
  const hasAmbiguousNumericDate = (value) => {{
    const raw = canonicalDigits(textOf(value));
    return Array.from(raw.matchAll(
      /(?<![0-9])([0-9]{{1,2}})[\\/.-]([0-9]{{1,2}})[\\/.-]([0-9]{{4}})(?![0-9])/gu
    )).some((match) => (
      Number(match[1]) >= 1
      && Number(match[1]) <= 12
      && Number(match[2]) >= 1
      && Number(match[2]) <= 12
    ));
  }};
  const dateSignatures = (value) => {{
    const raw = canonicalDigits(textOf(value));
    if (hasAmbiguousNumericDate(raw)) return new Set();
    const parts = raw.match(/[\\p{{L}}]+|[\\p{{N}}]+/gu) || [];
    const dateCandidates = [raw];
    for (let start = 0; start < parts.length; start += 1) {{
      for (let length = 3; length <= 5 && start + length <= parts.length; length += 1) {{
        const slice = parts.slice(start, start + length);
        const numericCount = slice.filter((part) => /\\p{{N}}/u.test(part)).length;
        if (numericCount >= 2 && slice.some((part) => /^\\p{{N}}{{4}}$/u.test(part))) {{
          dateCandidates.push(slice.join(' '));
        }}
      }}
    }}
    const signatures = new Set();
    const validatedDateSignature = (candidate) => {{
      const normalizedCandidate = canonicalDigits(textOf(candidate));
      let year = 0;
      let month = 0;
      let day = 0;
      const yearFirst = normalizedCandidate.match(
        /^([0-9]{{4}})[\\/.-]([0-9]{{1,2}})[\\/.-]([0-9]{{1,2}})$/u
      );
      const yearLast = normalizedCandidate.match(
        /^([0-9]{{1,2}})[\\/.-]([0-9]{{1,2}})[\\/.-]([0-9]{{4}})$/u
      );
      const localizedYearFirst = normalizedCandidate.match(
        /^([0-9]{{4}})[\\p{{L}}\\s]+([0-9]{{1,2}})[\\p{{L}}\\s]+([0-9]{{1,2}})[\\p{{L}}\\s]*$/u
      );
      if (yearFirst || localizedYearFirst) {{
        const matched = yearFirst || localizedYearFirst;
        year = Number(matched[1]);
        month = Number(matched[2]);
        day = Number(matched[3]);
      }} else if (yearLast) {{
        const first = Number(yearLast[1]);
        const second = Number(yearLast[2]);
        year = Number(yearLast[3]);
        if (first <= 12 && second > 12) {{
          month = first;
          day = second;
        }} else if (first > 12 && second <= 12) {{
          day = first;
          month = second;
        }} else {{
          return '';
        }}
      }} else {{
        const candidateParts = normalizedCandidate.match(
          /[\\p{{L}}]+|[0-9]+/gu
        ) || [];
        const yearTokens = candidateParts.filter(
          (part) => /^[0-9]{{4}}$/u.test(part)
        );
        const dayTokens = candidateParts.filter(
          (part) => (
            /^[0-9]{{1,2}}$/u.test(part)
            && Number(part) >= 1
            && Number(part) <= 31
          )
        );
        if (yearTokens.length !== 1 || dayTokens.length !== 1) return '';
        const timestamp = Date.parse(normalizedCandidate);
        if (!Number.isFinite(timestamp)) return '';
        const parsed = new Date(timestamp);
        year = Number(yearTokens[0]);
        month = parsed.getUTCMonth() + 1;
        day = Number(dayTokens[0]);
        if (parsed.getUTCFullYear() !== year || parsed.getUTCDate() !== day) return '';
      }}
      const validated = new Date(Date.UTC(year, month - 1, day));
      if (
        validated.getUTCFullYear() !== year
        || validated.getUTCMonth() + 1 !== month
        || validated.getUTCDate() !== day
      ) return '';
      return [year, month, day].join('-');
    }};
    for (const candidate of dateCandidates) {{
      if (!/\\p{{N}}{{4}}/u.test(candidate)) continue;
      const signature = validatedDateSignature(candidate);
      if (signature) signatures.add(signature);
    }}
    return signatures;
  }};
  const adjacentScriptContains = (candidate, expected) => {{
    let start = candidate.indexOf(expected);
    while (start >= 0) {{
      const before = start > 0 ? candidate[start - 1] : '';
      const afterIndex = start + expected.length;
      const after = afterIndex < candidate.length ? candidate[afterIndex] : '';
      const expectedStartsNumeric = /^[0-9]/u.test(expected);
      const expectedEndsNumeric = /[0-9]$/u.test(expected);
      if (
        !(expectedStartsNumeric && /[0-9]/u.test(before))
        && !(expectedEndsNumeric && /[0-9]/u.test(after))
      ) return true;
      start = candidate.indexOf(expected, start + 1);
    }}
    return false;
  }};
  const compatible = (expected, candidate) => {{
    const expectedNorm = normalize(expected);
    const candidateNorm = normalize(candidate);
    if (!expectedNorm || !candidateNorm) return false;
    const expectedRaw = canonicalDigits(unicodeText(expected));
    const candidateRaw = canonicalDigits(unicodeText(candidate));
    const hasAdjacencyScript = /[\\p{{Script=Han}}\\p{{Script=Hiragana}}\\p{{Script=Katakana}}]/u
      .test(expectedRaw);
    if (hasAdjacencyScript && adjacentScriptContains(candidateRaw, expectedRaw)) return true;
    if (hasAmbiguousNumericDate(expected) || hasAmbiguousNumericDate(candidate)) {{
      return (' ' + candidateNorm + ' ').includes(' ' + expectedNorm + ' ');
    }}
    const expectedDates = dateSignatures(expected);
    const expectedIsLocalizedNumericDate = /^\\s*\\p{{Nd}}{{4}}[\\p{{L}}\\s]+\\p{{Nd}}{{1,2}}[\\p{{L}}\\s]+\\p{{Nd}}{{1,2}}[\\p{{L}}\\s]*$/u
      .test(unicodeText(expected));
    if (
      expectedDates.size
      && (tokens(expected).length <= 3 || expectedIsLocalizedNumericDate)
      && [...dateSignatures(candidate)].some((signature) => expectedDates.has(signature))
    ) return true;
    if (!semanticCompatible(expected, candidate)) return false;
    const expectedSemanticMarkers = semanticIdentities(expected).markers;
    const expectedMarkerTokens = new Set();
    for (const identity of expectedSemanticMarkers) {{
      const separator = identity.lastIndexOf(':');
      if (separator < 0) continue;
      for (const token of tokens(identity.slice(0, separator))) {{
        expectedMarkerTokens.add(token);
      }}
    }}
    const expectedTokens = tokens(expected).filter(
      (token) => !expectedMarkerTokens.has(token)
    );
    const candidateTokens = new Set(tokens(candidate));
    if (expectedTokens.length === 1) return candidateTokens.has(expectedTokens[0]);
    return expectedTokens.every((token) => candidateTokens.has(token));
  }};
  const compactMatch = (expected, candidate) => {{
    if (!candidate) return '';
    const expectedText = textOf(expected).toLowerCase();
    const candidateText = textOf(candidate);
    const index = candidateText.toLowerCase().indexOf(expectedText);
    if (index >= 0) {{
      const start = Math.max(0, index - 100);
      const end = Math.min(candidateText.length, index + expectedText.length + 180);
      return `${{start > 0 ? '\u2026' : ''}}${{candidateText.slice(start, end)}}${{end < candidateText.length ? '\u2026' : ''}}`;
    }}
    return candidateText.length <= 320 ? candidateText : `${{candidateText.slice(0, 317)}}...`;
  }};
  const compactPreview = (candidate) => {{
    const candidateText = textOf(candidate);
    return candidateText.length <= 320 ? candidateText : `${{candidateText.slice(0, 317)}}...`;
  }};
  const findMatch = (expected) => {{
    const candidate = candidates.find((value) => compatible(expected, value)) || '';
    return compactMatch(expected, candidate);
  }};
  const required = args.required.map((expected) => ({{expected, match: findMatch(expected)}}));
  const forbidden = args.forbidden.map((expected) => ({{expected, match: findMatch(expected)}}));
  const missing = required.filter((item) => !item.match);
  const forbiddenFound = forbidden.filter((item) => item.match);
  return {{
    ok: missing.length === 0 && forbiddenFound.length === 0,
    url: location.href,
    title: document.title,
    required,
    forbidden,
    missing,
    forbidden_found: forbiddenFound,
    selector: args.selector || null,
    candidate_count: candidates.length,
    page_controls: {{
      form_count: scopeRoot.querySelectorAll('form, [role="form"]').length + (scopeRoot.matches('form, [role="form"]') ? 1 : 0),
      editable_control_count: Array.from(scopeRoot.querySelectorAll('input:not([type="hidden"]), textarea, select, [contenteditable="true"]')).filter(visible).length,
    }},
    candidates: candidates.slice(0, 20).map(compactPreview)
  }};
}})()
"""


def _ensure_browser_loop() -> asyncio.AbstractEventLoop:
    global _BROWSER_LOOP, _BROWSER_LOOP_THREAD
    with _BROWSER_LOOP_LOCK:
        if _BROWSER_LOOP is not None and _BROWSER_LOOP.is_running():
            return _BROWSER_LOOP
        loop = asyncio.new_event_loop()

        def _runner() -> None:
            asyncio.set_event_loop(loop)
            loop.run_forever()

        thread = threading.Thread(target=_runner, name="nullion-browser-loop", daemon=True)
        thread.start()
        _BROWSER_LOOP = loop
        _BROWSER_LOOP_THREAD = thread
        return loop


def _run(coro, *, timeout_seconds: float = 60.0) -> Any:
    """Run a browser coroutine on one shared loop.

    Browser backends keep session state and async locks. Running each sync tool
    call through a fresh event loop can wedge those locks across navigate /
    screenshot pairs, especially when attached to a visible CDP browser.

    A semaphore caps concurrency so that parallel agent tasks cannot exhaust
    the worker thread pool while waiting on browser I/O.
    """
    if not _BROWSER_SEMAPHORE.acquire(blocking=False):
        close = getattr(coro, "close", None)
        if close is not None:
            close()
        raise RuntimeError(
            f"Browser operation queue full — too many concurrent requests "
            f"(max {_MAX_CONCURRENT_BROWSER_OPS})"
        )
    try:
        loop = _ensure_browser_loop()
        future = asyncio.run_coroutine_threadsafe(coro, loop)
        try:
            remaining = tool_execution_remaining_seconds()
            return future.result(timeout=min(timeout_seconds, remaining) if remaining is not None else timeout_seconds)
        except Exception:
            future.cancel()
            raise
    finally:
        _BROWSER_SEMAPHORE.release()


def _workspace_html_preview_url(raw_url: str, *, principal_id: str | None) -> str | None:
    parsed = urlparse(raw_url)
    if parsed.scheme == "file":
        if parsed.netloc and parsed.netloc.lower() != "localhost":
            return None
        raw_path = url2pathname(parsed.path)
    elif not parsed.scheme:
        raw_path = raw_url
    else:
        return None

    path = Path(raw_path).expanduser()
    if not path.is_absolute() or path.suffix.lower() not in _LOCAL_PREVIEW_SUFFIXES:
        return None
    resolved = path.resolve(strict=False)
    if not resolved.is_file():
        return None

    roots = workspace_storage_roots_for_principal(principal_id, create=False)
    if any(path_is_within(resolved, root) for root in roots.all_roots()):
        return resolved.as_uri()
    return None


_PAGE_CONTROL_STATE_SCRIPT = """() => ({
  url: location.href,
  page_controls: {
    form_count: document.querySelectorAll('form, [role="form"]').length,
    editable_control_count: Array.from(document.querySelectorAll(
      'input:not([type="hidden"]), textarea, select, [contenteditable="true"]'
    )).filter(el => el.getClientRects().length && getComputedStyle(el).visibility !== 'hidden').length
  }
})"""


def _principal_allows_private_host_navigation(principal_id: str | None) -> bool:
    try:
        from nullion.connections import principal_has_admin_access

        return principal_has_admin_access(principal_id)
    except Exception:
        return False


def _supplied_read_failure(invocation, session_id):
    return _fail(invocation, "Navigate to the supplied page before reading it.", {
        "reason": "outside_supplied_sources", "executed": False, "session_id": session_id,
        "recovery": {"kind": "repair_precondition", "required_tool_names": ["browser_navigate"],
                     "retry_tool_name": invocation.tool_name},
    })


def _is_live_observation(invocation):
    context = invocation.flow_context or {}
    return context.get('prepare_live_observation') is True or context.get('flow_kind') == 'live_tracker'


def _listing_change_fields(items, fields):
    """A capture offset identifies a row in one read only. Never persist it across polls."""
    for field in ("canonical_url", "url"):
        if field in fields:
            values = [row.get(field) for row in items if isinstance(row, dict)]
            if (len(values) == len(items) and all(isinstance(v, str) and v for v in values)
                    and len(set(values)) == len(values)):
                return [field]
            break
    return []


def _project_text_capture_metadata(output, capture, *, include_links):
    if not isinstance(capture, dict):
        return
    if capture.get("section_records") and capture.get("text_visible"):
        output["atomic_text_capture"] = True
    for field in ('document_title', 'headings', 'heading_coverage', 'timestamps', 'section_records', 'section_coverage'):
        if field in capture:
            output[field] = capture[field]
    if include_links and isinstance(capture.get('links'), list):
        output.update(links=capture['links'], link_coverage=capture.get('link_coverage'))




def _serialized_browser_operation(method):
    """Keep page mutations and their typed evidence observations atomic."""

    @wraps(method)
    def _wrapped(self, invocation: ToolInvocation, *args, **kwargs):
        session_id = self._session_id(invocation)
        if (invocation.tool_name in SNAPSHOT_ACTIONS
                or invocation.tool_name == "browser_click_element" and invocation.arguments.get("element_id")):
            if failure := self._element_action_session_failure(invocation, session_id):
                return failure
        resolved = getattr(self._resolved_session_local, "by_invocation", None)
        if not isinstance(resolved, dict):
            resolved = {}
            self._resolved_session_local.by_invocation = resolved
        invocation_key = id(invocation)
        resolved[invocation_key] = session_id
        lock = self._session_operation_lock(session_id)
        remaining = tool_execution_remaining_seconds()
        acquired = lock.acquire(timeout=remaining) if remaining is not None else lock.acquire()
        try:
            if not acquired:
                return _fail(invocation, "Browser operation timed out waiting for the session.",
                             {"reason": "handler_timeout", "session_id": session_id})
            if method.__name__ != 'browser_read_pages':
                self._read_first_policy.invalidate_reads(invocation)
            result = method(self, invocation, *args, **kwargs)
            if (result.status == "completed" and isinstance(result.output, dict)
                    and method.__name__ in {"browser_run_js", "browser_extract_text", "browser_extract_items", "browser_extract_detail"}):
                # Only the native text capture can attest which document produced
                # its text. A second read can observe a completely different page.
                text_read = method.__name__ == "browser_extract_text"
                remaining = tool_execution_remaining_seconds()
                if (result.output.get("page_url") if text_read else remaining is None or remaining > 0.25):
                    try:
                        if text_read:
                            document_url = result.output.pop("page_url")
                        elif method.__name__ == 'browser_extract_detail':
                            state = _run(self._backend.run_js(session_id, _PAGE_CONTROL_STATE_SCRIPT), timeout_seconds=1)
                            document_url = state.get('url') if isinstance(state, dict) else state
                            controls = state.get('page_controls') if isinstance(state, dict) else None
                            if isinstance(controls, dict) and all(type(controls.get(key)) is int and controls[key]>=0
                                    for key in ('form_count', 'editable_control_count')):
                                result.output['page_controls'] = controls
                        else:
                            document_url = _run(self._backend.run_js(session_id, "() => location.href"), timeout_seconds=1)
                        if isinstance(document_url, str):
                            preview_url = _workspace_html_preview_url(document_url, principal_id=invocation.principal_id)
                            if preview_url is not None:
                                result.output["page_url"] = preview_url
                                result.output["source_document_path"] = url2pathname(urlparse(preview_url).path)
                            elif urlparse(document_url).scheme in {"http", "https"}:
                                result.output["page_url"] = document_url
                                self._read_first_policy.remember(invocation, document_url)
                                if method.__name__ in {"browser_extract_text", "browser_extract_detail"}:
                                    result.output['observation_setup'] = self._source_replay_recipe(invocation, session_id, document_url)
                                    result.output['observation_readiness'] = {
                                        'verified': bool(invocation.arguments.get('ready_selector') or invocation.arguments.get('ready_text')),
                                        'supported_parameters': ['ready_selector', 'ready_text']}
                                if method.__name__ == "browser_extract_text" and isinstance(result.output.get("text"), str):
                                    # A prior navigation receipt cannot prove
                                    # which document produced this extraction.
                                    result.output["result_kind"] = "browser_rendered_text"
                                    result.output["record"] = {"url": document_url,
                                        "text": result.output["text"], "selector": result.output.get("selector")}
                                    if result.output["observation_readiness"]["verified"]:
                                        result.output["captured_at"] = time.time()
                                        selector = result.output.get("selector")
                                        ready_text = invocation.arguments.get("ready_text")
                                        result.output["observation_readiness"]["scope_verified"] = bool(
                                            selector and (
                                                selector == invocation.arguments.get("ready_selector")
                                                or (isinstance(ready_text, str) and ready_text.strip()
                                                    and ready_text in result.output["text"])
                                            )
                                        )
                                    result.output["source_record_collections"] = [{"path": ["record"],
                                        "identity_fields": ["url"], "cardinality": "one"}]
                    except Exception:
                        pass
            remaining = tool_execution_remaining_seconds()
            if result.status == "failed" and remaining is not None and remaining <= 0:
                return _fail(invocation, "Browser operation timed out.",
                             {"reason": "handler_timeout", "session_id": session_id})
            return result
        finally:
            if acquired:
                lock.release()
            resolved.pop(invocation_key, None)

    return _wrapped


# A view that takes more presses than this is not repeated by a tracker.
MAX_VIEW_PRESSES = 4


class BrowserTools:
    """Sync wrappers around the async backend, registered as kernel tools."""

    def __init__(self, backend: BrowserBackend, pool: BrowserSessionPool, policy: BrowserPolicy,
                 *, model_client_getter=None) -> None:
        self._backend = backend
        self._pool = pool
        self._policy = policy
        self._model_client_getter = model_client_getter
        from nullion.plugins.browser_plugin.browser_reads import BrowserReadFirstPolicy
        self._read_first_policy = BrowserReadFirstPolicy()
        self._cleanup_lock = threading.Lock()
        self._sessions_by_scope: dict[str, set[str]] = {}
        self._paused_leases: dict[str, tuple[str, threading.Timer]] = {}
        self._spent_confirmations: set[str] = set()
        # The button that was pressed under a yes, or may have been. Until the person looked, another press can order twice.
        self._pressed_confirmations: dict[str, str] = {}
        # What one yes for a whole booking covers, by its lease. See booking_yes.
        self._agreements: dict[str, object] = {}
        # A yes for the same harmless button until the request is done. See repeat_yes.py.
        self._repeated: dict[str, object] = {}
        # The last press per tab that waits for a yes, and the addresses of held links.
        self._held_presses: dict[str, dict] = {}
        # What was pressed or filled in since a tab loaded its page: (address before it, target or None).
        self._page_steps: dict[str, list[tuple]] = {}
        self._held_links: dict[tuple[str, str], dict] = {}
        self._active_session_lock = threading.Lock()
        self._active_sessions_by_principal: dict[str, tuple[str, float]] = {}
        self._issued_sessions_by_scope: dict[str, set[str]] = {}
        self._recovery_sessions_by_scope: dict[str, str] = {}
        self._page_assertion_lock = threading.Lock()
        self._page_assertion_contracts: dict[tuple[str, str], dict[str, object]] = {}
        self._session_operation_locks_lock = threading.Lock()
        self._session_operation_locks: weakref.WeakValueDictionary[str, threading.RLock] = (
            weakref.WeakValueDictionary()
        )
        self._resolved_session_local = threading.local()

    def session_browser_mode(self, invocation):
        mode_getter = getattr(self._backend, "mode_for_session", None)
        return mode_getter(self._session_id(invocation)) if callable(mode_getter) else "configured"

    def session_browser_connection(self, invocation):
        getter = getattr(self._backend, 'browser_task_connection', None)
        return _run(getter(self._session_id(invocation))) if callable(getter) else None

    def open_for_person(self, invocation, url):
        """Runtime-only: leave this page open in the visible browser for the person. Nullion never closes that tab.

        Only for a page to look at, such as a filled cart, never for an address that adds, orders or sends something.
        """
        from .person_tab import NOT_OPENED, open_tab_for_person

        def not_opened(reason, message=None):
            return _fail(invocation, message or NOT_OPENED[reason], {"opened_for_person": False, "reason": reason})

        if self._link_key(invocation, url) in self._held_links:
            return not_opened("needs_the_persons_press")  # A yes for that press stays as it is.
        try:
            self._policy.check_url(url, allow_private_host=_principal_allows_private_host_navigation(invocation.principal_id))
        except BrowserPolicyViolation as error:
            return not_opened("address_refused", str(error))
        try:
            # The same connection as tasks get. Another browser would not have the cart.
            connection = None if self.session_browser_mode(invocation) == "headless" else self.session_browser_connection(invocation)
        except Exception:
            logger.warning("No browser connection to open a page for the person", exc_info=True)
            return not_opened("browser_unavailable")
        if reason := open_tab_for_person(url, connection[0] if connection else None):
            return not_opened(reason)
        return _ok(invocation, {"opened_for_person": True, "page_url": url})

    def _order_page(self, invocation, *, tab=None):
        """The browser that has the cart and the policy for it, or the reason why an order is not possible here."""
        from copy import copy

        mark = (invocation.flow_context or {}).get("_order_press")
        if not _principal_allows_private_host_navigation(invocation.principal_id) or tab is not None and (
                not isinstance(mark, dict) or mark.get("tab") != tab):
            return None, None, "not_allowed"
        try:
            connection = None if self.session_browser_mode(invocation) == "headless" else self.session_browser_connection(invocation)
        except Exception:
            logger.warning("No browser connection for the page of an order", exc_info=True)
            connection = None
        policy = copy(self._policy)
        policy.block_private = False  # As for every page that an admin opens.
        return connection and connection[0], policy, None if connection and connection[0] else "no_shared_browser"

    def prepare_order(self, invocation, url, control=None):
        """Runtime-only: open the last page of an order in its own tab and read it for the person's card. Presses nothing.

        Without `control`, the page must have exactly one button that says it orders. Its name is in the result.
        """
        from . import order_page

        shown = None
        endpoint, policy, reason = self._order_page(invocation)
        if reason is None:
            try:
                policy.check_url(url)
                shown, reason = order_page.prepare(url, control, endpoint, invocation.principal_id, policy)
            except BrowserPolicyViolation:
                reason = "address_refused"
        return _fail(invocation, order_page.REASONS[reason], {"reason": reason}) if reason else _ok(invocation, shown)

    def place_order(self, invocation, order_tab, shown, box=None, *, whole=False):
        """Runtime-only, after the person's yes: compare everything the card showed, then press the button once.

        With `whole`, nobody saw a card, so no amount on the page may have changed. One call for each tab. Without the mark that the runtime sets for this very tab, nothing is touched.
        """
        from . import order_page

        endpoint, policy, reason = self._order_page(invocation, tab=order_tab)
        done = {"pressed": False, "reason": reason, "changed": []} if reason else order_page.place(
            order_tab, shown, box, endpoint, invocation.principal_id, policy, whole)
        return _ok(invocation, done) if done["pressed"] else _fail(invocation, order_page.REASONS[done["reason"]], done)

    def close_order(self, order_tab):
        """Runtime-only: close the tab of an order."""
        from . import order_page

        order_page.close(order_tab)

    @_serialized_browser_operation
    def saved_form_post(self, invocation, source_url, submission, option_value):
        """Runtime-only operation for an operator-saved scheduled action."""
        try:
            self._policy.check_url(
                submission.url,
                allow_private_host=_principal_allows_private_host_navigation(invocation.principal_id),
            )
        except BrowserPolicyViolation:
            return _fail(invocation, "The saved submission destination is blocked.",
                         {"reason": "submission_network_denied", "not_dispatched": True})
        from nullion.plugins.browser_plugin.press_guard import saved_form_script

        try:
            judged = _run(self._backend.run_js(self._session_id(invocation), saved_form_script(
                submission.url, {**submission.fields, submission.option_field: option_value})), timeout_seconds=5)
            held = judged["held"]
        except Exception as error:
            logger.debug("Could not judge the saved form", exc_info=True)
            return _fail(invocation, "The page could not be checked, so the saved form was not sent.",
                         {**_browser_failure_output(error), "reason": "page_check_failed", "not_dispatched": True})
        if held:
            result = self._held_press(invocation, self._session_id(invocation), page_url=source_url,
                                      control="the saved form", held_because=held)
            result.output["not_dispatched"] = True
            return result
        try:
            evidence = _run(self._backend.post_saved_form(
                self._session_id(invocation), source_url, submission, option_value,
            ), timeout_seconds=15)
        except Exception as error:
            return _fail(invocation, "The site did not confirm the submission.",
                         {**_browser_failure_output(error), "reason": "submission_transport_failed"})
        if evidence.get("confirmed") is True:
            return _ok(invocation, evidence)
        return _fail(invocation, "The site did not confirm the submission.", evidence)

    def browser_task_read_preflight(self, invocation):
        from nullion.plugins.browser_plugin.browser_reads import browser_task_read_preflight
        urls = (invocation.arguments.get("url"), *(invocation.arguments.get("read_urls") or ()))
        if (held := self._held_address(invocation, *urls)) is not None:
            return held
        return browser_task_read_preflight(self, invocation)

    def browser_task_native_controls(self, invocation):
        url = invocation.arguments["url"]
        context = invocation.flow_context or {}
        if context.get("_grounded_browser_interaction_url") != url:
            from nullion.plugins.browser_plugin.browser_reads import browser_interaction_discovery_required

            # Only a direct entry can start a native read. After discovery
            # use a captured destination, never an unobserved model URL.
            if context.get("_browser_entry_after_discovery") is False and not context.get("_runtime_supplied_only"):
                if (read := self.browser_task_read_preflight(invocation)) is not None:
                    return read
            return browser_interaction_discovery_required(invocation)
        arguments = {key: invocation.arguments[key] for key in ("url", "ready_text", "ready_selector")
                     if invocation.arguments.get(key)}
        if context.get("resumed_browser_page") == url and context.get("browser_session_id"):
            # Navigation to the same address can reset the prepared form.
            arguments.pop("url", None)
        arguments["session_id"] = "interaction-" + hashlib.sha256(url.encode()).hexdigest()[:16]
        result = self.browser_snapshot(replace(invocation, arguments=arguments), prefer_content_controls=True)
        result.output.update(completion_scope="tool_step")
        return result

    def _headless_mode_authorized(self, invocation):
        configured = getattr(self._backend, '_configured', self._backend)
        if getattr(configured, 'BACKEND_NAME', None) == 'playwright' and getattr(configured, '_headless', False) is True:
            return True  # The deployment itself explicitly uses headless.
        context = invocation.flow_context or {}
        choice = context.get('browser_mode_selection') or {}
        return (choice.get('mode') == 'headless' and choice.get('principal_id') == invocation.principal_id
            and bool(choice.get('source_turn_id')) and bool(choice.get('source_invocation_id')))

    def _issued_sessions(self, invocation: ToolInvocation) -> set[str]:
        with self._active_session_lock:
            return set().union(*(self._issued_sessions_by_scope.get(key, ())
                                 for key in self._active_session_keys(invocation)))

    def _element_action_session_failure(self, invocation: ToolInvocation, session_id: str) -> ToolResult | None:
        if not self._page_assertion_scope_id(invocation):
            return None
        if invocation.tool_name != "browser_select_combobox" and not invocation.arguments.get("element_id"):
            return None
        context = invocation.flow_context or {}
        supplied = str(invocation.arguments.get("session_id") or "").strip()
        bound = str(context.get("browser_session_id") or "").strip()
        is_implicit = supplied in {"", "default", context.get("_active_code_mode_session_id")}
        is_exact = supplied == session_id or (
            not is_implicit and self._scoped_model_session_id(invocation, supplied) == session_id)
        if bound:
            if is_implicit or is_exact:
                return None
            candidates = {session_id}
        else:
            candidates = self._issued_sessions(invocation)
            unowned_shared_tab = session_id == DEFAULT_AGENT_BROWSER_SESSION_ID and session_id not in candidates
            if not candidates or (len(candidates) == 1 and not unowned_shared_tab):
                return None
            if not is_implicit and is_exact and session_id in candidates:
                return None
        return _fail(invocation, "The requested control needs an exact browser tab.",
                     self._control_refresh(invocation, "browser_session_selection_required", candidates))

    @staticmethod
    def _control_refresh(invocation, reason, sessions):
        """Only for a control action known not to have run."""
        return {
            "reason": "invalid_tool_arguments", "executed": False, "validation": {"code": reason},
            "recovery": {"kind": "correct_arguments", "retry_tool_name": invocation.tool_name,
                         "approval_bypass": False, "required_tool_names": ["browser_snapshot"],
                         "argument_constraints": {"session_id": {"enum": sorted(sessions)}},
                         "instruction": "Refresh the intended tab. Use an enabled control from the current snapshot "
                                        "with its exact session_id and element_id."},
        }

    def _session_id(self, invocation: ToolInvocation) -> str:
        resolved = getattr(self._resolved_session_local, "by_invocation", None)
        if isinstance(resolved, dict):
            cached_session_id = resolved.get(id(invocation))
            if isinstance(cached_session_id, str) and cached_session_id:
                return cached_session_id
        recovery_scope = self._active_session_key(invocation)
        with self._active_session_lock:
            if (invocation.tool_name == "browser_open" and invocation.arguments.get("mode") == "headless"
                    and self._headless_mode_authorized(invocation)):
                # Even an explicit shared/UI session id must not move another
                # task into this request's newly selected headless browser.
                self._recovery_sessions_by_scope[recovery_scope] = self._scoped_model_session_id(invocation, "headless-recovery")
            recovery_session = self._recovery_sessions_by_scope.get(recovery_scope)
        if recovery_session:
            return recovery_session
        raw_session_id = str(invocation.arguments.get("session_id", "") or "").strip()
        context = invocation.flow_context if isinstance(invocation.flow_context, dict) else {}
        bound_session_id = str(context.get("browser_session_id") or "").strip()
        if bound_session_id:
            return bound_session_id
        # Tools return physical session IDs. Reusing one in its owning scope
        # must not hash it again as a new model-chosen alias.
        if raw_session_id:
            issued = self._issued_sessions(invocation)
            if raw_session_id in issued:
                return raw_session_id
            # A program ID never names a browser tab. A read of the current
            # page can use ordinary active-tab selection. Mutations still
            # need an unambiguous owned target.
            if raw_session_id == context.get("_active_code_mode_session_id") and self._page_assertion_scope_id(invocation):
                if invocation.tool_name == "browser_snapshot" and not invocation.arguments.get("url"):
                    raw_session_id = ""
                elif len(issued) == 1 and (invocation.tool_name in FORM_ACTIONS
                                           or invocation.tool_name in {"browser_scroll", "browser_run_js"}):
                    only = next(iter(issued))
                    if only != DEFAULT_AGENT_BROWSER_SESSION_ID or invocation.tool_name in SNAPSHOT_ACTIONS:
                        return only
        if self._uses_shared_default_session():
            if raw_session_id == DEFAULT_AGENT_BROWSER_SESSION_ID:
                return DEFAULT_AGENT_BROWSER_SESSION_ID
            if raw_session_id and raw_session_id != "default":
                return self._scoped_model_session_id(invocation, raw_session_id)
            active_session_id = self._recent_active_session_id(invocation)
            if active_session_id:
                return active_session_id
            scope = self._active_session_key(invocation)
            digest = hashlib.sha256(scope.encode("utf-8")).hexdigest()[:16]
            return f"task-{digest}"
        if raw_session_id and raw_session_id != "default":
            return self._scoped_model_session_id(invocation, raw_session_id)
        active_session_id = self._recent_active_session_id(invocation)
        if active_session_id:
            return active_session_id
        scope = str(context.get("browser_session_scope") or self._cleanup_scope(invocation))
        digest = hashlib.sha256(scope.encode("utf-8")).hexdigest()[:16]
        return f"default-{digest}"

    @staticmethod
    def _scoped_model_session_id(invocation: ToolInvocation, raw_session_id: str) -> str:
        context = invocation.flow_context if isinstance(invocation.flow_context, dict) else {}
        browser_scope = str(context.get("browser_session_scope") or "").strip()
        scope = f"browser_session_scope:{browser_scope}" if browser_scope else ""
        if not scope:
            scope = str(invocation.capsule_id or "").strip()
        if not scope:
            for key in ("request_id", "turn_id"):
                if value := str(context.get(key) or "").strip():
                    scope = f"{key}:{value}"
                    break
        if not scope:
            scope = str(invocation.principal_id or "global")
        digest = hashlib.sha256(f"{scope}\0{raw_session_id}".encode("utf-8")).hexdigest()[:16]
        return f"task-{digest}"

    def _cleanup_scope(self, invocation: ToolInvocation) -> str:
        return str(invocation.capsule_id or invocation.principal_id or "global")

    def _uses_shared_default_session(self) -> bool:
        backend_name = str(getattr(self._backend, "BACKEND_NAME", "") or "").strip().lower()
        if backend_name == "cdp":
            return True
        if backend_name == "auto":
            return os.environ.get("NULLION_BROWSER_HEADLESS", "").strip().lower() != "true"
        return False

    def _connection_notice_output(self) -> dict[str, Any]:
        notice_fn = getattr(self._backend, "connection_notice", None)
        if not callable(notice_fn):
            return {}
        notice = str(notice_fn() or "").strip()
        if not notice:
            return {}
        return {
            "browser_connection_notice": notice,
            "used_shared_authenticated_browser": False,
        }

    def _remember_session(self, invocation: ToolInvocation, session_id: str, *, active: bool = True) -> None:
        if active and invocation.tool_name != "browser_assert_page_state":
            self._remember_active_session(invocation, session_id)
        if self._uses_shared_default_session() and session_id == DEFAULT_AGENT_BROWSER_SESSION_ID:
            return
        scope = self._cleanup_scope(invocation)
        with self._cleanup_lock:
            self._sessions_by_scope.setdefault(scope, set()).add(session_id)
            context = invocation.flow_context if isinstance(invocation.flow_context, dict) else {}
            owner = str(context.get("browser_session_owner") or "").strip()
            if owner:
                self._sessions_by_scope.setdefault(owner, set()).add(session_id)

    def _retain_requested_context(self, invocation: ToolInvocation, session_id: str) -> dict[str, object]:
        # This runtime-owned conversation identity cannot come from model args.
        # A durable owner prevents request cleanup from destroying explicitly
        # retained UI state; the existing conversation-stop/close paths release it.
        if invocation.arguments.get("keep_open") is not True:
            return {}
        context = invocation.flow_context or {}
        quote = " ".join(str(invocation.arguments.get("retention_request_evidence") or "").split())
        request = " ".join(str(context.get("current_user_request") or "").split())
        if not quote or not request or quote not in request:
            return {"browser_context_retained": False, "retention_reason": "explicit_request_evidence_required"}
        conversation_id = context.get("conversation_id")
        if not isinstance(conversation_id, str) or not conversation_id:
            return {"browser_context_retained": False, "retention_reason": "conversation_identity_required"}
        with self._cleanup_lock:
            self._sessions_by_scope.setdefault("conversation:" + conversation_id, set()).add(session_id)
        return {"browser_context_retained": True}

    def _active_session_keys(self, invocation: ToolInvocation) -> tuple[str, ...]:
        context = invocation.flow_context if isinstance(invocation.flow_context, dict) else {}
        browser_scope = str(context.get("browser_session_scope") or "").strip()
        if browser_scope:
            return (f"browser_session_scope:{browser_scope}",)
        capsule_id = str(invocation.capsule_id or "").strip()
        if capsule_id:
            return (f"capsule_id:{capsule_id}",)
        for key in ("request_id", "turn_id"):
            value = str(context.get(key) or "").strip()
            if value:
                return (f"{key}:{value}",)
        principal_key = str(invocation.principal_id or "").strip()
        if principal_key:
            return (principal_key,)
        return ("global",)

    def _active_session_key(self, invocation: ToolInvocation) -> str:
        return self._active_session_keys(invocation)[0]

    def _remember_active_session(self, invocation: ToolInvocation, session_id: str) -> None:
        session_id = str(session_id or "").strip()
        if not session_id:
            return
        with self._active_session_lock:
            remembered_at = time.monotonic()
            for key in self._active_session_keys(invocation):
                self._active_sessions_by_principal[key] = (session_id, remembered_at)
                self._issued_sessions_by_scope.setdefault(key, set()).add(session_id)

    def _recent_active_session_id(self, invocation: ToolInvocation, *, exclude: str | None = None) -> str | None:
        now = time.monotonic()
        with self._active_session_lock:
            for key in self._active_session_keys(invocation):
                item = self._active_sessions_by_principal.get(key)
                if not item:
                    continue
                session_id, remembered_at = item
                if now - remembered_at > _ACTIVE_BROWSER_SESSION_TTL_SECONDS:
                    self._active_sessions_by_principal.pop(key, None)
                    continue
                if exclude and session_id == exclude:
                    continue
                return session_id
        return None

    def _forget_session(self, session_id: str) -> None:
        with self._cleanup_lock:
            empty_scopes: list[str] = []
            for scope, session_ids in self._sessions_by_scope.items():
                session_ids.discard(session_id)
                if not session_ids:
                    empty_scopes.append(scope)
            for scope in empty_scopes:
                self._sessions_by_scope.pop(scope, None)
        with self._active_session_lock:
            for key, value in tuple(self._recovery_sessions_by_scope.items()):
                if value == session_id:
                    self._recovery_sessions_by_scope.pop(key, None)
            for key in list(self._issued_sessions_by_scope):
                self._issued_sessions_by_scope[key].discard(session_id)
                if not self._issued_sessions_by_scope[key]:
                    del self._issued_sessions_by_scope[key]
            stale_keys = [
                key
                for key, (active_session_id, _remembered_at) in self._active_sessions_by_principal.items()
                if active_session_id == session_id
            ]
            for key in stale_keys:
                self._active_sessions_by_principal.pop(key, None)
        self._forget_page_assertion_contract(session_id)
        self._page_steps.pop(session_id, None)

    @staticmethod
    def _page_assertion_scope_id(invocation: ToolInvocation) -> str:
        context = invocation.flow_context if isinstance(invocation.flow_context, dict) else {}
        if browser_scope := str(context.get("browser_session_scope") or "").strip():
            return f"browser_session_scope:{browser_scope}"
        if capsule_id := str(invocation.capsule_id or "").strip():
            return capsule_id
        for key in ("request_id", "turn_id"):
            if value := str(context.get(key) or "").strip():
                return f"{key}:{value}"
        return ""

    def _session_operation_lock(self, session_id: str) -> threading.RLock:
        with self._session_operation_locks_lock:
            return self._session_operation_locks.setdefault(session_id, threading.RLock())

    def _forget_page_assertion_contract(self, session_id: str, *, scope_id: str | None = None) -> None:
        with self._page_assertion_lock:
            keys = [
                key
                for key in self._page_assertion_contracts
                if key[0] == session_id and (scope_id is None or key[1] == scope_id)
            ]
            for key in keys:
                self._page_assertion_contracts.pop(key, None)

    def _forget_page_assertion_scope(self, scope_id: str) -> None:
        if not scope_id:
            return
        with self._page_assertion_lock:
            keys = [key for key in self._page_assertion_contracts if key[1] == scope_id]
            for key in keys:
                self._page_assertion_contracts.pop(key, None)

    def _remember_page_assertion_contract(
        self,
        invocation: ToolInvocation,
        session_id: str,
        *,
        required: list[str],
        forbidden: list[str],
        selector: str | None,
    ) -> None:
        scope_id = self._page_assertion_scope_id(invocation)
        if not scope_id:
            return
        contract: dict[str, object] = {
            "required": tuple(required),
            "forbidden": tuple(forbidden),
            "selector": selector,
        }
        with self._page_assertion_lock:
            self._page_assertion_contracts[(session_id, scope_id)] = contract

    def _remembered_page_assertion_selector(
        self,
        invocation: ToolInvocation,
        session_id: str,
    ) -> str | None:
        scope_id = self._page_assertion_scope_id(invocation)
        if not scope_id:
            return None
        with self._page_assertion_lock:
            contract = self._page_assertion_contracts.get((session_id, scope_id))
            selector = contract.get("selector") if isinstance(contract, dict) else None
        return str(selector).strip() if isinstance(selector, str) and selector.strip() else None

    def _current_page_assertion(
        self,
        invocation: ToolInvocation,
        session_id: str,
    ) -> dict[str, object] | None:
        """Re-run the turn-scoped typed contract at the evidence-read boundary.

        This observation is taken immediately after the browser returns the
        candidate evidence. It therefore verifies the page that produced that
        evidence instead of guessing whether an earlier click was an anchor,
        a navigation, or an application route.
        """

        scope_id = self._page_assertion_scope_id(invocation)
        if not scope_id:
            return None
        with self._page_assertion_lock:
            cached = self._page_assertion_contracts.get((session_id, scope_id))
            contract = dict(cached) if isinstance(cached, dict) else None
        if contract is None:
            return None
        required = [str(value) for value in contract.get("required", ())]
        forbidden = [str(value) for value in contract.get("forbidden", ())]
        selector_value = contract.get("selector")
        selector = str(selector_value) if selector_value else None
        assertion_script = _browser_assert_page_state_script(required=required, forbidden=forbidden, selector=selector)
        try:
            result = _run(self._backend.run_js(session_id, assertion_script))
        except Exception as exc:
            result = {
                "ok": False,
                "reason": "current_page_assertion_failed",
                "error": _compact_failure_message(exc),
                "required": [{"expected": value, "match": ""} for value in required],
                "forbidden": [{"expected": value, "match": ""} for value in forbidden],
                "missing": [{"expected": value, "match": ""} for value in required],
                "forbidden_found": [],
                "selector": selector,
            }
        if not isinstance(result, dict):
            result = {
                "ok": False,
                "reason": "invalid_current_page_assertion_result",
                "required": [{"expected": value, "match": ""} for value in required],
                "forbidden": [{"expected": value, "match": ""} for value in forbidden],
                "missing": [{"expected": value, "match": ""} for value in required],
                "forbidden_found": [],
                "selector": selector,
            }
        result = self._canonical_page_assertion_result(
            result,
            required=required,
            forbidden=forbidden,
            selector=selector,
        )
        return {
            "schema_version": 1,
            "kind": "page_state_assertion",
            "session_id": session_id,
            "verified": result.get("ok") is True,
            "contract": {
                "required": required,
                "forbidden": forbidden,
                "selector": selector,
            },
            "result": result,
        }

    @staticmethod
    def _assertion_selector(assertion: dict[str, object] | None) -> str | None:
        if not isinstance(assertion, dict):
            return None
        contract = assertion.get("contract")
        if not isinstance(contract, dict):
            return None
        selector = contract.get("selector")
        return str(selector).strip() if isinstance(selector, str) and selector.strip() else None

    def _runtime_dom_detail_extraction(
        self,
        session_id: str,
        *,
        selector: str | None,
        match_document_title: bool = False,
        allow_private: bool = False,
    ) -> dict[str, object] | None:
        """Read the current document through the shared detail adapter."""
        from .crawl4ai_records import read_semantic_detail

        script = _browser_extract_detail_script(selector=selector, match_document_title=match_document_title)
        if match_document_title:
            result, semantic = _run(read_semantic_detail(
                lambda read_script: self._backend.run_js(session_id, read_script), script, self._policy,
                selector=selector, allow_private=allow_private, require_primary_heading=True,
            ))
        else:
            result = _run(self._backend.run_js(session_id, script))
            semantic = False
        if not isinstance(result, dict) or result.get("ok") is not True:
            return None
        record = result.get("record")
        page = result.get("page")
        if not isinstance(record, dict) or not isinstance(page, dict):
            return None
        record_scope = str(result.get("record_scope") or "").strip()
        if record_scope not in {"semantic_record", "selected_root"}:
            return None
        title = str(record.get("title") or "").strip()
        url = str(record.get("url") or "").strip()
        if not title or not url:
            return None
        substantive_keys = (
            "price_text",
            "price",
            "price_candidates",
            "availability",
            "rating",
            "description",
            "details",
            "bullets",
            "ingredients",
            "features",
        )
        if not any(record.get(key) for key in substantive_keys):
            return None
        declaration = {"path": ["record"], "identity_fields": ["title", "url"], "cardinality": "one"}
        if observed_text := result.get("observed_text"):
            record = {**record, "observed_text": observed_text}
            declaration.update(context_fields=["price", "availability", "observed_text"],
                               context_widths={"observed_text": 2000})
        return {
            "schema_version": _BROWSER_DOM_DETAIL_SCHEMA_VERSION,
            "kind": _BROWSER_DOM_DETAIL_KIND,
            "origin": _BROWSER_DOM_DETAIL_ORIGIN,
            "session_id": session_id,
            "selector": selector,
            "record_scope": record_scope,
            "page": dict(page),
            "record": dict(record),
            **({"detail_schema_status": "semantic", "coverage": result["coverage"]} if semantic else {}),
            "source_record_collections": [declaration],
        }

    @staticmethod
    def _mapping_has_detail_record_shape(value: object) -> bool:
        if not isinstance(value, dict):
            return False
        has_title = any(
            str(value.get(key) or "").strip()
            for key in ("title", "name", "productTitle", "product_title")
        )
        has_url = any(
            str(value.get(key) or "").strip()
            for key in ("url", "href", "link", "action_url", "booking_url")
        )
        has_detail = any(
            value.get(key)
            for key in (
                "price_text",
                "price",
                "price_candidates",
                "availability",
                "rating",
                "description",
                "details",
                "bullets",
                "ingredients",
                "features",
            )
        )
        return bool(has_title and has_url and has_detail)

    @staticmethod
    def _canonical_page_assertion_result(
        result: dict[str, object],
        *,
        required: list[str],
        forbidden: list[str],
        selector: str | None,
    ) -> dict[str, object]:
        """Echo the cached contract in every typed revalidation outcome."""

        normalized = dict(result)

        def _states(key: str, labels: list[str]) -> tuple[list[dict[str, str]], bool]:
            raw_states = result.get(key)
            by_label: dict[str, str] = {}
            schema_valid = isinstance(raw_states, list)
            if isinstance(raw_states, list):
                for raw_state in raw_states:
                    if not isinstance(raw_state, dict):
                        schema_valid = False
                        continue
                    expected = str(raw_state.get("expected") or "").strip()
                    if expected not in labels or expected in by_label:
                        schema_valid = False
                        continue
                    raw_match = raw_state.get("match")
                    if not isinstance(raw_match, str):
                        schema_valid = False
                    by_label[expected] = str(raw_match or "").strip()
            schema_valid = schema_valid and len(by_label) == len(labels)
            return (
                [
                    {"expected": label, "match": by_label.get(label, "")}
                    for label in labels
                ],
                schema_valid,
            )

        required_states, required_schema_valid = _states("required", required)
        forbidden_states, forbidden_schema_valid = _states("forbidden", forbidden)
        normalized["required"] = required_states
        normalized["forbidden"] = forbidden_states
        normalized["selector"] = selector
        missing_labels = {
            state["expected"]
            for state in required_states
            if not state["match"]
        }
        normalized["missing"] = [
            {"expected": label, "match": ""}
            for label in required
            if label in missing_labels
        ]
        forbidden_found_labels = {
            state["expected"]
            for state in forbidden_states
            if state["match"]
        }
        forbidden_matches = {
            state["expected"]: state["match"]
            for state in forbidden_states
        }
        normalized["forbidden_found"] = [
            {"expected": label, "match": forbidden_matches.get(label, "")}
            for label in forbidden
            if label in forbidden_found_labels
        ]
        normalized["ok"] = (
            result.get("ok") is True
            and required_schema_valid
            and forbidden_schema_valid
            and not missing_labels
            and not forbidden_found_labels
        )
        return normalized

    def action_review_context(self, invocation: ToolInvocation, results) -> dict[str, object]:
        """Project the exact observed control, never a sampled page prefix."""
        args = invocation.arguments
        if not any(args.get(key) for key in ('element_id', 'role', 'name', 'text')):
            return {}
        session_id = self._session_id(invocation)
        for result in reversed(list(results)):
            output = result.output if isinstance(result.output, dict) else {}
            if output.get('session_id') != session_id or result.status != 'completed' or result.error:
                continue
            if result.tool_name == 'browser_snapshot' or (
                result.tool_name in {'browser_run_task', 'browser_click', 'browser_click_element',
                                     'browser_click_id', 'browser_select_combobox'}
                and isinstance(output.get('snapshot'), dict)):
                snapshot = output.get('snapshot')
                if not isinstance(snapshot, dict):
                    return {'status': 'needs_current_snapshot', 'session_id': session_id}
                rows = snapshot.get('elements') or []
                def matches(row):
                    if not isinstance(row, dict): return False
                    if args.get('element_id'): return row.get('element_id') == args['element_id']
                    tests = []
                    for key in ('role', 'name', 'text'):
                        if args.get(key):
                            actual = (row.get('label') or row.get('text')) if key == 'name' else row.get(key)
                            tests.append(actual == args[key])
                    return bool(tests) and all(tests)
                targets = [row for row in rows if matches(row)]
                return {'status': 'observed' if len(targets) == 1 else 'target_not_unique',
                    'source_invocation_id': result.invocation_id, 'session_id': session_id,
                    'page_url': snapshot.get('url'), 'match_count': len(targets),
                    'target': targets[0] if len(targets) == 1 else None}
            if result.tool_name in PAGE_MUTATIONS:
                return {'status': 'needs_current_snapshot', 'session_id': session_id,
                    'reason': 'Page interaction followed the retained snapshot'}
        return {'status': 'needs_current_snapshot', 'session_id': session_id}

    def _visible_editable_field_candidates(self, session_id: str, *, limit: int = 8) -> list[dict[str, object]]:
        run_js = getattr(self._backend, "run_js", None)
        if not callable(run_js):
            return []
        try:
            snapshot = _run(run_js(session_id, _browser_snapshot_script(max_elements=80)))
        except Exception:
            return []
        if not isinstance(snapshot, dict):
            return []
        raw_elements = snapshot.get("elements")
        if not isinstance(raw_elements, list):
            return []
        candidates: list[dict[str, object]] = []
        for element in raw_elements:
            if not isinstance(element, dict):
                continue
            if not element.get("visible") or element.get("disabled") or not element.get("editable"):
                continue
            candidate: dict[str, object] = {}
            for key in ("element_id", "role", "label", "placeholder", "name", "type", "value"):
                value = str(element.get(key) or "").strip()
                if value:
                    candidate[key] = value[:120]
            if candidate:
                candidates.append(candidate)
            if len(candidates) >= max(1, limit):
                break
        return candidates

    def _field_failure_output(
        self,
        *,
        session_id: str,
        target: dict[str, object],
        text: object,
        error: object,
    ) -> dict[str, object]:
        output: dict[str, object] = {
            **(_browser_failure_output(error) if isinstance(error, BaseException) else {}),
            "reason": _browser_failure_reason(error),
            "message": _compact_failure_message(error),
            "session_id": session_id,
            "target": dict(target),
            "text_length": len(str(text or "")),
        }
        if output["reason"] != "browser_action_failed" and not output.get("requires_user_choice"):
            # One field that is missing or closed says nothing about typing elsewhere.
            output["failure_scope"] = "invocation"
        candidates = [] if output.get("requires_user_choice") else self._visible_editable_field_candidates(session_id)
        if candidates:
            output["visible_editable_fields"] = candidates
        return output

    def retain_paused_sessions(self, *, source_scope: str, browser_scope: str,
            request_owner: str | None, session_id: str | None = None) -> str | None:
        """Hold issued tabs from this request while it is waiting for a reply."""

        from uuid import uuid4

        with self._cleanup_lock, self._active_session_lock:
            owned = self._sessions_by_scope.get(source_scope, set())
            owned = owned | self._sessions_by_scope.get(request_owner or "", set())
            issued = self._issued_sessions_by_scope.get(f"browser_session_scope:{browser_scope}", set())
            sessions = issued & owned
            if session_id:
                sessions.intersection_update({session_id})
            if not sessions:
                return None
            lease_id = "paused-browser:" + uuid4().hex
            expiry = threading.Timer(_ACTIVE_BROWSER_SESSION_TTL_SECONDS, self.close_paused_lease,
                args=(lease_id,))
            expiry.daemon = True
            self._paused_leases[lease_id] = (browser_scope, expiry)
            self._sessions_by_scope[lease_id] = sessions
        expiry.start()
        return lease_id

    def read_agreement(self, session_id: str, terms, days=None) -> tuple:
        """What one yes for the whole booking in this tab would cover, and the terms that its page does not show."""
        from nullion.plugins.browser_plugin.booking_yes import agree, has_clock, ticking

        page, url, _ = self._read_order_page(session_id)
        if not page:
            return None, []
        clocks = {}
        if has_clock(page):
            # Only a second look tells a clock that runs from the time of a booking.
            before = page
            time.sleep(1.2)
            page, url, _ = self._read_order_page(session_id)
            if not page:
                return None, []
            clocks = ticking(before, page)
        return agree(session_id, page, url, self._held_presses.get(session_id), terms, clocks, days)

    def _read_order_page(self, session_id):
        from nullion.plugins.browser_plugin.press_guard import order_page_script

        try:
            read = _run(self._backend.run_js(session_id, "({page: " + order_page_script(None) + ", url: location.href, "
                "watch: (state => state ? {live: state.live, held: !!state.held} : {live: false})(window[Symbol.for('nullion.press')])})"), timeout_seconds=5)
            return read["page"], read["url"], read["watch"]
        except Exception:
            logger.debug("Could not read the page of an order", exc_info=True)
            return None, None, None

    def keep_agreement(self, lease_id: str, session_id: str, agreed) -> None:
        with self._cleanup_lock:
            for lease, kept in tuple(self._agreements.items()):
                if kept.until is not None and kept.until <= time.monotonic():
                    # Without what it covers, it would count as a yes for any one press.
                    self._spent_confirmations.add(lease)
                    self._agreements.pop(lease)
            self._agreements[lease_id] = agreed
        # The yes is for the last button, also if another one was held last.
        self._held_presses[session_id] = dict(agreed.press)

    def allow_repeats(self, lease_id: str, session_id: str, offered) -> None:
        from nullion.plugins.browser_plugin.repeat_yes import IDLE_SECONDS, RepeatYes

        with self._cleanup_lock:
            self._repeated = {lease: kept for lease, kept in self._repeated.items() if kept.until > time.monotonic()}
            self._repeated[lease_id] = RepeatYes(session_id, offered["control"], offered["site"], time.monotonic() + IDLE_SECONDS)

    def adopt_paused_sessions(self, lease_id: str, *, browser_scope: str, destination_scope: str) -> bool:
        from nullion.plugins.browser_plugin.booking_yes import YES_SECONDS

        with self._cleanup_lock, self._active_session_lock:
            lease = self._paused_leases.get(lease_id)
            sessions = self._sessions_by_scope.get(lease_id)
            if lease is None or lease[0] != browser_scope or not sessions:
                return False
            self._sessions_by_scope.setdefault(destination_scope, set()).update(sessions)
            self._sessions_by_scope.pop(lease_id)
            self._paused_leases.pop(lease_id)
            lease[1].cancel()
            if (agreed := self._agreements.get(lease_id)) is not None:
                agreed.until = time.monotonic() + YES_SECONDS
            key = f"browser_session_scope:{browser_scope}"
            active = self._active_sessions_by_principal.get(key)
            if active and active[0] in sessions:
                self._active_sessions_by_principal[key] = (active[0], time.monotonic())
            return True

    def close_paused_lease(self, lease_id: str, retry: int = 0) -> None:
        with self._cleanup_lock:
            if not lease_id.startswith("paused-browser:") or lease_id not in self._sessions_by_scope:
                return
        self.close_tracked_sessions(lease_id)
        with self._cleanup_lock:
            if retry >= 2 or lease_id not in self._sessions_by_scope:
                return
        timer = threading.Timer(5, self.close_paused_lease, args=(lease_id, retry + 1))
        timer.daemon = True
        timer.start()

    def close_tracked_sessions(self, scope_id: str | None = None) -> None:
        self._read_first_policy.clear(scope_id)
        if scope_id is None:
            with self._page_assertion_lock:
                self._page_assertion_contracts.clear()
        else:
            self._forget_page_assertion_scope(str(scope_id))
        with self._cleanup_lock:
            if scope_id is None:
                for _, timer in self._paused_leases.values():
                    timer.cancel()
                self._paused_leases.clear()
                session_ids = {
                    session_id
                    for scoped_session_ids in self._sessions_by_scope.values()
                    for session_id in scoped_session_ids
                }
                self._sessions_by_scope.clear()
            else:
                lease = self._paused_leases.pop(scope_id, None)
                if lease:
                    lease[1].cancel()
                    self._agreements.pop(scope_id, None)
                    self._repeated.pop(scope_id, None)
                session_ids = set(self._sessions_by_scope.pop(str(scope_id), set()))
                sessions_still_in_use = {
                    session_id
                    for scoped_session_ids in self._sessions_by_scope.values()
                    for session_id in scoped_session_ids
                }
                session_ids.difference_update(sessions_still_in_use)
        for session_id in sorted(session_ids):
            with self._session_operation_lock(session_id):
                with self._cleanup_lock:
                    if any(
                        session_id in scoped_session_ids
                        for scoped_session_ids in self._sessions_by_scope.values()
                    ):
                        continue
                try:
                    try:
                        _run(self._backend.close_session(session_id), timeout_seconds=5)
                    except Exception:
                        _run(self._backend.close_session(session_id), timeout_seconds=5)
                except Exception:
                    # Keep the exact lease so a later cleanup can retry it.
                    # A failed close must not erase ownership of a live tab.
                    with self._cleanup_lock:
                        self._sessions_by_scope.setdefault(str(scope_id or "pending-cleanup"), set()).add(session_id)
                    logger.warning("Browser session cleanup failed for %s", session_id, exc_info=True)
                    continue
                with self._cleanup_lock:
                    if any(
                        session_id in scoped_session_ids
                        for scoped_session_ids in self._sessions_by_scope.values()
                    ):
                        continue
                self._forget_session(session_id)

    # ── Tools ─────────────────────────────────────────────────────────────────

    @_serialized_browser_operation
    def browser_read_pages(self, invocation: ToolInvocation) -> ToolResult:
        pages = invocation.arguments.get("pages") or ()
        if (held := self._held_address(invocation, *(
                page.get("url") if isinstance(page, dict) else page for page in pages))) is not None:
            return held
        from nullion.plugins.browser_plugin.browser_reads import read_pages
        return read_pages(self, invocation)

    @_serialized_browser_operation
    def browser_open(self, invocation: ToolInvocation) -> ToolResult:
        if invocation.arguments.get('mode') == 'headless' and not self._headless_mode_authorized(invocation):
            return _fail(invocation, 'Use the configured browser. Headless mode requires a verified user selection.', {
                'reason':'invalid_tool_arguments','executed':False,
                'recovery':{'kind':'correct_arguments','retry_tool_name':'browser_open',
                    'argument_constraints':{'mode':{'enum':['configured']}},
                    'instruction':'Open the configured browser. Do not change browser mode without a native user selection.'}})
        session_id = self._session_id(invocation)
        self._remember_session(invocation, session_id)
        self._forget_page_assertion_contract(
            session_id,
            scope_id=self._page_assertion_scope_id(invocation),
        )
        try:
            mode = invocation.arguments.get("mode")
            if mode is not None:
                selector = getattr(self._backend, "select_mode", None)
                if selector is None:
                    raise ValueError("This browser backend does not support task-local mode selection")
                _run(selector(session_id, mode))
            result = _run(self._backend.open(session_id))
            retained = self._retain_requested_context(invocation, session_id)
            return _ok(invocation, {"result": result, "session_id": session_id, "browser_mode": self.session_browser_mode(invocation), **retained, **self._connection_notice_output()})
        except Exception as e:
            return _fail(invocation, f"Open failed: {e}", _browser_failure_output(e))

    @_serialized_browser_operation
    def browser_navigate(self, invocation: ToolInvocation) -> ToolResult:
        url = invocation.arguments.get("url", "")
        if not url:
            return _fail(invocation, "Missing required argument: url")
        if (held := self._held_address(invocation, url)) is not None:
            return held
        navigate_url = _workspace_html_preview_url(str(url), principal_id=invocation.principal_id)
        try:
            if navigate_url is None:
                self._policy.check_url(
                    str(url),
                    allow_private_host=_principal_allows_private_host_navigation(invocation.principal_id),
                )
                navigate_url = str(url)
        except BrowserPolicyViolation as e:
            return _fail(invocation, str(e))

        session_id = self._session_id(invocation)
        self._remember_session(invocation, session_id)
        self._forget_page_assertion_contract(
            session_id,
            scope_id=self._page_assertion_scope_id(invocation),
        )
        self._page_steps.pop(session_id, None)
        try:
            result = _run(self._backend.navigate(session_id, navigate_url))
            context = invocation.flow_context or {}
            saved = context.get("observation_setup_arguments") if context.get("flow_kind") == "live_tracker" else None
            for target in (saved or {}).get("then_press") or ():
                shown = self._perform_browser_action(invocation, session_id, self._click_element, target, view=True)
                if shown.status != "completed":
                    return shown
            return _ok(invocation, {"result": result, "session_id": session_id,
                "result_kind": "browser_navigation", "page_url": str(navigate_url),
                "state_verification": {"navigation_completed": True, "controls_verified": False},
                "next_step": "This receipt confirms navigation only. Inspect the loaded page and follow observed links "
                    "until the requested destination controls are verified before claiming a form or control is open. "
                    "Do not type or submit without authorization.",
                **self._retain_requested_context(invocation, session_id), **self._connection_notice_output()})
        except Exception as e:
            failure = _browser_failure_output(e)
            if failure.get('failure_reason') in {'source_error','source_timeout'}:
                # Policy was checked above and an actual source navigation was
                # attempted. A failed read can justify another controller;
                # don't make that controller repeat the same lightweight read.
                self._read_first_policy.remember(invocation, str(url))
            return _fail(invocation, f"Navigation failed: {e}", failure)

    @_serialized_browser_operation
    def browser_click(self, invocation: ToolInvocation) -> ToolResult:
        selector = invocation.arguments.get("selector", "")
        if not selector:
            return _fail(invocation, "Missing required argument: selector")
        session_id = self._session_id(invocation)
        self._remember_session(invocation, session_id)
        return self._perform_browser_action(invocation, session_id, self._click, str(selector))

    def _click(self, invocation, session_id, selector, observation):
        try:
            page = {"page": observation.page} if observation is not None else {}
            _run(self._backend.click(session_id, selector, **page))
            output: dict[str, object] = {"clicked": selector, "session_id": session_id}
            return _ok(invocation, output)
        except Exception as e:
            return _fail(invocation, f"Click failed: {e}", _browser_failure_output(e))

    @_serialized_browser_operation
    def browser_click_element(self, invocation: ToolInvocation) -> ToolResult:
        element_id = str(invocation.arguments.get("element_id") or "").strip()
        session_id = self._session_id(invocation)
        if element_id:
            self._remember_session(invocation, session_id)
            return self._perform_browser_action(invocation, session_id, self._click_id, element_id)
        target = {
            key: invocation.arguments.get(key)
            for key in ("selector", "label", "placeholder", "role", "name", "text")
            if invocation.arguments.get(key)
        }
        if not target:
            return _fail(invocation, "Missing target: provide selector, label, placeholder, text, or role/name")
        self._remember_session(invocation, session_id)
        return self._perform_browser_action(invocation, session_id, self._click_element, target)

    def _click_element(self, invocation, session_id, target, observation):
        from nullion.plugins.browser_plugin.browser_session import BrowserTargetError

        try:
            page = {"page": observation.page} if observation is not None else {}
            click_element = getattr(self._backend, "click_element", None)
            if callable(click_element):
                _run(click_element(session_id, target, **page))
            else:
                selector = str(target.get("selector") or "").strip()
                if not selector:
                    raise BrowserTargetError("semantic_target_unsupported")
                _run(self._backend.click(session_id, selector, **page))
            output: dict[str, object] = {"clicked": target, "session_id": session_id}
            return _ok(invocation, output)
        except BrowserTargetError as e:
            return _fail(invocation, f"Click failed: {e}", {"reason": e.reason, "executed": False,
                "session_id": session_id, "recovery": {"kind": "correct_arguments",
                    "retry_tool_name": invocation.tool_name, "required_tool_names": ["browser_snapshot"],
                    "instruction": "Refresh the same tab and use element_id or a semantic target for a visible control."}})
        except Exception as e:
            return _fail(invocation, f"Click failed: {e}", _browser_failure_output(e))

    @_serialized_browser_operation
    def browser_type(self, invocation: ToolInvocation) -> ToolResult:
        selector = invocation.arguments.get("selector", "")
        text = invocation.arguments.get("text", "")
        if not selector:
            return _fail(invocation, "Missing required argument: selector")
        session_id = self._session_id(invocation)
        self._remember_session(invocation, session_id)
        self._field_will_change(invocation)
        try:
            # A line break in the text can press Enter.
            return self._watched_press(invocation, session_id, lambda: (
                _run(self._backend.type_text(session_id, str(selector), str(text))),
                _ok(invocation, {"typed": len(str(text)), "session_id": session_id}))[1])
        except Exception as e:
            return _fail(invocation, f"Type failed: {e}", _browser_failure_output(e))

    @_serialized_browser_operation
    def browser_type_field(self, invocation: ToolInvocation) -> ToolResult:
        text = invocation.arguments.get("text", "")
        target = {
            key: invocation.arguments.get(key)
            for key in ("selector", "label", "placeholder", "role", "name")
            if invocation.arguments.get(key)
        }
        if not target:
            return _fail(invocation, "Missing target: provide selector, label, placeholder, or role/name")
        session_id = self._session_id(invocation)
        if (stop := self._page_not_open(invocation, session_id)) is not None:
            return stop
        self._remember_session(invocation, session_id)
        self._field_will_change(invocation)

        def fill():
            type_field = getattr(self._backend, "type_field", None)
            if callable(type_field):
                _run(type_field(session_id, target, str(text)))
            else:
                selector = str(target.get("selector") or target.get("label") or target.get("name") or "")
                _run(self._backend.type_text(session_id, selector, str(text)))
            return _ok(invocation, {"typed": len(str(text)), "target": target, "session_id": session_id})

        try:
            return self._watched_press(invocation, session_id, fill)
        except Exception as e:
            return _fail(
                invocation,
                f"Type failed: {e}",
                self._field_failure_output(session_id=session_id, target=target, text=text, error=e),
            )

    def _wait_for_source_readiness(self, invocation, session_id, *, controls=False, observe=True):
        requested = False
        for key, selector in (("ready_selector", True), ("ready_text", False)):
            if invocation.arguments.get(key):
                requested = True
                value = str(invocation.arguments[key])
                _run(self._backend.wait_for(session_id, value if selector else None,
                    None, None if selector else value, 5))
        # Explicit landmarks and post-action captures own their waits.
        if observe and not requested and (wait := getattr(self._backend, "wait_for_document_load", None)):
            remaining = tool_execution_remaining_seconds()
            timeout = DOCUMENT_READY_SECONDS if remaining is None else min(DOCUMENT_READY_SECONDS, remaining / 2)
            if timeout > 0:
                _run(wait(session_id, timeout, controls=controls))

    @staticmethod
    def _source_read_failure(invocation, session_id, action, error):
        failure = _browser_failure_output(error)
        if failure.get("failure_reason") == "source_timeout" and (
                invocation.arguments.get("ready_selector") or invocation.arguments.get("ready_text")):
            return _fail(invocation, "The selected results landmark did not become visible.",
                {"reason": "source_not_ready", "failure_reason": "source_not_ready", "session_id": session_id,
                 "page_state_preserved": True,
                 "recovery": {"kind": "correct_arguments", "retry_tool_name": invocation.tool_name,
                              "required_tool_names": ["browser_snapshot"],
                              "argument_constraints": {"inspect_current_results_first": True,
                                                       "supported_parameters": ["ready_selector", "ready_text"],
                                                       "wait_seconds": 5}}})
        return _fail(invocation, f"{action} failed: {error}", failure)

    def _remember_press(self, session_id, before, result, target=None):
        """Without a clear result the page can have got the press, so it counts as one that no recipe can repeat."""
        if result is not None and result.status == "completed":
            self._remember_step(session_id, before, target(result) if target is not None else None)
        elif result is None or result.output.get("executed") is not False:
            self._remember_step(session_id, before)

    def _remember_step(self, session_id, before, target=None):
        self._page_steps.setdefault(session_id, []).append((before, target))

    @staticmethod
    def _pressed_target(perform, arguments, result):
        """The pressed control in words that a fresh page has too. An element ID exists only in this tab."""
        if perform.__name__ == "_click_element":
            return arguments[0]
        if perform.__name__ == "_click":
            return {"selector": arguments[0]}
        if perform.__name__ == "_click_id":
            before = (result.output.get("result") or {}).get("before") or {}
            label = " ".join(str(before.get("text") or "").split())
            return {"text": label} if 0 < len(label) <= 200 else None
        return None

    def _source_replay_recipe(self, invocation, session_id, url):
        """How a fresh tab gets to what this read shows, or nothing if that cannot be repeated."""
        presses = []
        for before, target in reversed(self._page_steps.get(session_id, ())):
            if before is not None and before != url:
                break  # That press opened this address, so the address alone is enough.
            if target is None:
                return []  # Something was filled in, chosen or confirmed.
            presses.insert(0, target)
        if len(presses) > MAX_VIEW_PRESSES:
            return []
        steps = [{"tool_name": "browser_navigate", "arguments": {"url": url, **({"then_press": presses} if presses else {})}}]
        for key, argument in (("ready_selector", "selector"), ("ready_text", "text")):
            if invocation.arguments.get(key):
                steps.append({"tool_name": "browser_wait_for", "arguments": {argument: invocation.arguments[key]}})
        return steps

    def _details_on_page(self, invocation, session_id, action, arguments):
        """The filled contact or payment fields that this press could send, or why it cannot run.

        The person confirms such a press first. One confirmation covers one press. Changing a field afterwards
        needs a new one. Nobody can confirm inside a saved job, so there the press is left to the person.
        """
        if action == self._select_combobox or (action == self._click_element and isinstance(arguments[0], dict)
                                               and arguments[0].get("role") in CHOICE_ROLES):
            self._field_will_change(invocation)
            return ()
        if action not in (self._click, self._click_element, self._click_id, None):
            return ()
        if action is None and _flow_context_is_scheduled_task_run(invocation.flow_context):
            return ()  # Jobs read pages with scripts. What a script presses or sends is watched anyway.
        element_id = arguments[0] if action == self._click_id else None
        run_js = getattr(self._backend, "run_js", None)
        if run_js is None:
            return ()
        try:
            page = _run(run_js(session_id, details_to_send_script(element_id)), timeout_seconds=5)
        except Exception as exc:
            # Never press unchecked. A page that is still loading answers on the next try.
            logger.debug("Could not check the page for details to send", exc_info=True)
            return self._page_not_checked(invocation, session_id, exc)
        if isinstance(page, dict) and page.get("choice"):
            self._field_will_change(invocation)
        if not isinstance(page, dict) or not page.get("fields"):
            return ()
        return self._script_refused(invocation, session_id) if action is None else tuple(page["fields"])

    @staticmethod
    def _page_not_checked(invocation, session_id, error):
        return _fail(invocation, "The page could not be checked before this action. Nothing was done.", {
            **_browser_failure_output(error), "reason": "page_check_failed", "executed": False,
            "failure_scope": "invocation", "session_id": session_id})

    def _held_press(self, invocation, session_id, **seen):
        """The press was not made. In a chat the person can confirm it, in a saved job nobody can."""
        if _flow_context_is_scheduled_task_run(invocation.flow_context):
            return _fail(invocation, "This press can buy, book, pay, cancel or send something. A job never does that.", {
                "reason": "press_left_to_person", "failure_reason": "press_left_to_person", "executed": False,
                "failure_scope": "invocation", "session_id": session_id, **seen,
                "next_step": "Do not press it in another way. Finish everything else of the job. Say in the message "
                             "what was not done and that the person can have it done in the chat."})
        confirmation = (invocation.flow_context or {}).get("browser_action_confirmed")
        if confirmation in self._pressed_confirmations:
            seen["already_pressed"] = self._pressed_confirmations[confirmation]
        return _fail(invocation, "This press can buy, book, pay, cancel or send something, so the person confirms it first.", {
            "reason": "tool_precondition_unmet", "failure_reason": "confirmation_required",
            "executed": False, "session_id": session_id, **seen,
            "recovery": {"kind": "repair_precondition", "retry_tool_name": invocation.tool_name,
                         "required_tool_names": ["request_tool_scope"],
                         "instruction": "Check that every needed field is filled. If any are missing, ask for all of "
                                        "them with browser_details_question in request_tool_scope. Otherwise use its "
                                        "browser_action_confirmation: the exact next action, its days, and in terms the page's own "
                                        "text for the place, the person, the time, the total and the cancellation rule. Do not press the button in another way."},
        })

    def _open_confirmation(self, invocation):
        """The person's confirmation in this turn, unless a press or an edit has used it up."""
        context = invocation.flow_context or {}
        confirmation = context.get("browser_action_confirmed")
        if not confirmation or _flow_context_is_scheduled_task_run(context):
            return None
        with self._cleanup_lock:
            return None if confirmation in self._spent_confirmations else confirmation

    def _press_within_agreement(self, invocation, session_id, agreed, press):
        """Press under one yes for the whole booking. Each press is compared with the card first.

        The first try lets only a button on the way pass, so it is known which of the two kinds a press was, also
        when the page is replaced. If the last button is held there, it is compared and pressed once. That always ends the yes.
        """
        from nullion.plugins.browser_plugin.booking_yes import REASONS, changed

        def ended(reason, result=None):
            self._field_will_change(invocation)
            result = result or press()
            if result.output.get("executed") is False:
                result.output["confirmation_ended"] = REASONS.get(reason, reason)
            return result

        if reason := changed(agreed, *self._read_order_page(session_id), last=False):
            return ended(reason)
        agreed.watched = True
        result = press(between={"shown": agreed.shown, **{key: agreed.press[key] for key in ("url", "place")}})
        if result.output.get("failure_reason") != "confirmation_required":
            agreed.between += result.output.pop("passed_on_the_way", False)
            return result
        held = self._held_presses.get(session_id) or {}
        if any(held.get(key) != agreed.press[key] for key in ("place", "control", "why")):
            return ended("Another button was pressed that needs its own confirmation.", result)
        agreed.watched = False  # What the watch held now is this very press.
        if reason := changed(agreed, *self._read_order_page(session_id), last=True):
            return ended(reason, result)
        try:
            return press(confirmed={**agreed.press, "shown": agreed.shown, "whole": True})
        finally:
            self._field_will_change(invocation)

    def _press_again(self, invocation, session_id, repeated, press):
        """Press under a yes for the same button. Every press is judged first without a yes, as if there were none."""
        result = press(again=False)
        if result.output.get("failure_reason") != "confirmation_required":
            return result
        held = self._held_presses.get(session_id) or {}
        if not result.output.get("filled_fields") and repeated.covers(session_id, held):
            repeated.used()
            result = press(again=held)
            # Held although it was allowed: the page changed between the two tries.
            if result.output.get("failure_reason") != "confirmation_required":
                return result
        with self._cleanup_lock:
            self._repeated.pop((invocation.flow_context or {}).get("browser_action_repeats"), None)
        return result

    def _watched_press(self, invocation, session_id, act, *, script=False, details=(), view=False, target=None,
                       between=None, confirmed=None, again=None):
        """Run one action while the page watches what it really presses. See press_guard.

        `details` names the personal details that the page holds. A press that can send them needs a yes too.
        `view` is a press from a saved recipe that only shows another part of the page. It has no confirmation.
        `target` returns how a fresh page can repeat the press, from its result.
        `between` and `confirmed` come from a yes for a whole booking, for a button on the way and for the last one.
        `again` comes from a yes for the same button: False for the first look without a yes, then the press it held.
        """
        from nullion.plugins.browser_plugin.booking_yes import YES_SECONDS
        from nullion.plugins.browser_plugin.press_guard import arm_script, verdict_script
        from nullion.tools import begin_tool_action

        run_js = getattr(self._backend, "run_js", None)
        if run_js is None:
            if view:
                return self._page_not_checked(invocation, session_id, RuntimeError("no page script"))
            result = None
            try:
                return (result := act())
            finally:
                self._remember_press(session_id, None, result)
        context = invocation.flow_context or {}
        if (again is None and not (script or view or _flow_context_is_scheduled_task_run(context))
                and (repeated := self._repeated.get(context.get("browser_action_repeats")))):
            return self._press_again(invocation, session_id, repeated, partial(
                self._watched_press, invocation, session_id, act, details=details, target=target))
        confirmation = None if script or view else self._open_confirmation(invocation)
        agreed = self._agreements.get(confirmation)
        if agreed is not None and agreed.session != session_id:
            agreed = confirmation = None
        if agreed is not None and between is None and confirmed is None:
            return self._press_within_agreement(invocation, session_id, agreed, partial(
                self._watched_press, invocation, session_id, act, details=details, target=target))
        watched = YES_SECONDS if between else 0
        held_before = confirmed or again or self._held_presses.get(session_id)
        stop_watching = None
        try:
            if (watch := getattr(self._backend, "watch_new_pages", None)) is not None:
                # The page can change between this check and the press.
                stop_watching = _run(watch(session_id, arm_script(script=script, details=bool(details), new_page=True, view=view, watched=watched)), timeout_seconds=5)
            armed = _run(run_js(session_id, arm_script(
                allowed=bool(confirmation or again) and between is None, between=between, watched=watched,
                single=bool(confirmed), script=script, confirmed=held_before, details=bool(details),
                held_url=(held_before or {}).get("url"), view=view)), timeout_seconds=5)
            if not isinstance(armed, dict) or not (armed.get("armed") or armed.get("refused")):
                raise RuntimeError("The page did not answer the check.")
        except Exception as error:
            logger.debug("Could not watch the page before an action", exc_info=True)
            self._stop_watching(stop_watching)
            return self._page_not_checked(invocation, session_id, error)
        if armed.get("refused"):
            self._stop_watching(stop_watching)
            return self._script_refused(invocation, session_id)
        if (confirmation or again) and not begin_tool_action():
            self._stop_watching(stop_watching)
            return ToolResult(invocation.invocation_id, invocation.tool_name, "failed",
                {"reason": "request_cancelled", "executed": False})
        seen, result = {}, None
        try:
            result = act()
        finally:
            try:
                seen = _run(run_js(session_id, verdict_script(keep=script or view or bool(confirmed or between))), timeout_seconds=5) or {}
            except Exception:
                logger.debug("The page changed while it was watched", exc_info=True)
                seen = {"gone": True}
            self._stop_watching(stop_watching)
            # `held` alone says that the press was stopped. On the way, the last button was never let through.
            if confirmation and between is None and any(seen.get(key) for key in ("used", "passed", "touched", "gone")):
                self._pressed_confirmations[confirmation] = str((held_before or {}).get("control") or "")
            if again:
                self._held_presses.pop(session_id, None)
            # Without a clear answer the confirmation counts as used, so nothing is ever sent twice on one yes.
            # A held press ends it as well: the person said yes to something else.
            if confirmation and between is None and (seen.get("used") or seen.get("gone") or seen.get("held")):
                self._field_will_change(invocation)
                self._held_presses.pop(session_id, None)
                self._held_links.pop(self._link_key(invocation, (held_before or {}).get("href")), None)
            if script:
                if seen.get("gone") or seen.get("changed") or seen.get("url") != armed.get("url"):
                    # A script can show another view as well, and no recipe can repeat it.
                    self._remember_step(session_id, armed.get("url"))
            elif not isinstance(seen.get("held"), dict):
                self._remember_press(session_id, armed.get("url"), result, None if confirmation or again else target)
        held = seen.get("held")
        if (confirmed or between) and isinstance(held, dict) and any(seen.get(key) for key in ("passed", "touched", "stepped", "gone")):
            # Part of the press reached the page, or the page was replaced. So nothing may say that it was not made.
            result.output["further_press_held"] = (
                "The button may have been pressed already. Another press after it was held. Check the site's own "
                "confirmation. Do not press again before the person confirms it.")
            self._pressed_confirmations.setdefault(confirmation, str(held.get("control") or ""))
            held = None
            self._field_will_change(invocation)
        if not isinstance(held, dict):
            if between is not None and (seen.get("stepped") or seen.get("gone")):
                result.output["passed_on_the_way"] = True
            if view and result.status == "completed" and (seen.get("gone") or seen.get("url") != armed.get("url")):
                return _fail(invocation, "This press opens another page, so it is not repeated.", {
                    "reason": "press_left_the_view", "failure_reason": "source_replay_required", "session_id": session_id})
            if seen.get("unsent") and not view:
                result.output["request_not_sent"] = (
                    "The script tried to send data to the site. That request was stopped. Scripts here only read.")
            return result
        if held.get("why") == "link" and not (script or view):
            return self._open_link(invocation, session_id, str(held.get("href") or ""))
        self._held_presses[session_id] = held
        if held.get("href"):
            self._held_links[self._link_key(invocation, held["href"])] = held
        return self._held_press(invocation, session_id, page_url=held.get("url"), control=held.get("control"),
                                held_because=held.get("why"), **{key: True for key in ("only_sends", "repeats") if held.get(key)},
                                **({"amounts": held["amounts"][:12]} if held.get("amounts") else {}),
                                **({"filled_fields": list(details)} if details else {}))

    @staticmethod
    def _stop_watching(stop):
        if stop is not None:
            try:
                _run(stop(), timeout_seconds=3)
            except Exception:
                logger.debug("Could not stop watching for a new page", exc_info=True)

    @staticmethod
    def _script_refused(invocation, session_id):
        return _fail(invocation, "A script cannot act on this page, because it can buy, book, pay or send something here.", {
            "reason": "tool_precondition_unmet", "failure_reason": "native_controls_required",
            "executed": False, "session_id": session_id,
            "recovery": {"kind": "repair_precondition", "retry_tool_name": invocation.tool_name,
                         "required_tool_names": ["browser_snapshot"],
                         "instruction": "Read the page with browser_snapshot and use its controls."}})

    @staticmethod
    def _link_key(invocation, url):
        return str(invocation.principal_id), str(url or "").split("#")[0]

    def _held_address(self, invocation, *urls):
        """Opening the address of a held link would be the same press in another way, also in another tab.

        A yes opens it only if this link was the last press that this tab held. A yes for a whole booking never does.
        """
        key = next((key for key in (self._link_key(invocation, url) for url in urls) if key in self._held_links), None)
        if key is None:
            return None
        held, session_id = self._held_links[key], self._session_id(invocation)
        last = self._held_presses.get(session_id) or {}
        if confirmation := self._open_confirmation(invocation):
            whole = confirmation in self._agreements
            self._field_will_change(invocation)
            if not whole and len(urls) == 1 and self._link_key(invocation, last.get("href")) == key:
                self._held_presses.pop(session_id, None)
                self._held_links.pop(key, None)
                self._pressed_confirmations[invocation.flow_context["browser_action_confirmed"]] = str(held.get("control") or "")
                return None
        self._held_presses[session_id] = held
        return self._held_press(invocation, session_id, page_url=held.get("url"),
                                control=held.get("control"), held_because=held.get("why"))

    def _open_link(self, invocation, session_id, url):
        """Open the address of a link whose click could do more than that."""
        try:
            self._policy.check_url(url, allow_private_host=_principal_allows_private_host_navigation(invocation.principal_id))
            _run(self._backend.navigate(session_id, url))
            self._page_steps.pop(session_id, None)
        except BrowserPolicyViolation as error:
            return _fail(invocation, str(error))
        except Exception as error:
            return _fail(invocation, f"Click failed: {error}", _browser_failure_output(error))
        return _ok(invocation, {"clicked": url, "opened_link": url, "session_id": session_id})

    def _page_not_open(self, invocation, session_id):
        """A named tab that this request never opened is empty. Say so at once instead of searching it for a field."""
        context = invocation.flow_context or {}
        named = str(invocation.arguments.get("session_id") or "").strip()
        if (named in {"", "default", DEFAULT_AGENT_BROWSER_SESSION_ID} or context.get("browser_session_id")
                or not self._page_assertion_scope_id(invocation) or session_id in self._issued_sessions(invocation)):
            return None
        return _fail(invocation, "No page is open in this tab yet.", {
            "reason": "tool_precondition_unmet", "failure_reason": "page_not_open",
            "executed": False, "session_id": session_id,
            "recovery": {"kind": "repair_precondition", "retry_tool_name": invocation.tool_name,
                         "required_tool_names": ["browser_snapshot"],
                         "instruction": "Open the page with browser_snapshot and its url. Then use the returned "
                                        "session_id and element_id."}})

    def _field_will_change(self, invocation):
        """A confirmation covers the details the person saw. A later edit ends it."""
        if confirmation := (invocation.flow_context or {}).get("browser_action_confirmed"):
            with self._cleanup_lock:
                self._spent_confirmations.add(confirmation)
                self._agreements.pop(confirmation, None)

    def _perform_browser_action(self, invocation, session_id, perform, *arguments, view=False):
        details = self._details_on_page(invocation, session_id, perform, arguments)
        if isinstance(details, ToolResult):
            return details
        if "enter-frame" in json.dumps(arguments, default=str):
            # The page inside a frame is not watched.
            return self._held_press(invocation, session_id, held_because="frame")

        def action(*args):
            return self._watched_press(invocation, session_id, lambda: perform(*args), details=details, view=view,
                                       target=lambda result: self._pressed_target(perform, arguments, result))

        plan = invocation.arguments.get("observe_after")
        if plan is None:
            result = action(invocation, session_id, *arguments, None)
            if result.status == "completed" and result.output.get("selection_status") == "option_activated":
                return self._capture_action_outcome(invocation, result, None, None, [])
            return result
        condition = {key: plan[key] for key in ACTION_LANDMARK_KEYS if key in plan}
        conditions = plan.get("ready_any") or ([condition] if condition else [])
        observation = None
        baseline_records = None
        try:
            start = getattr(self._backend, "start_action_observation", None)
            try:
                if callable(start):
                    observation = _run(start(session_id), timeout_seconds=2.5)
            except Exception as error:
                return _fail(invocation, "Could not pin the browser action tab.",
                             {"reason": "action_tab_unavailable", **_browser_failure_output(error),
                              "executed": False, "session_id": session_id})
            if observation is None:
                return _fail(invocation, "Could not pin the browser action tab.",
                             {"reason": "action_tab_unavailable", "executed": False, "session_id": session_id})
            if conditions:
                try:
                    _run(observation.read_baseline(conditions), timeout_seconds=0.75)
                except Exception:
                    logger.debug("Could not read action landmark baseline", exc_info=True)
                if plan.get("verify_records"):
                    baseline_records = self._read_action_record_baseline(observation, plan["verify_records"])
            if tool_execution_cancelled():
                return _fail(invocation, "Browser action cancelled before dispatch.",
                             {"reason": "request_cancelled", "executed": False, "session_id": session_id})
            observation.arm()
            result = action(invocation, session_id, *arguments, observation)
            if result.status != "completed":
                return result
            return self._capture_action_outcome(invocation, result, observation, plan, conditions, baseline_records)
        finally:
            if observation is not None:
                asyncio.run_coroutine_threadsafe(observation.close(), _ensure_browser_loop())

    def _capture_action_outcome(self, invocation, result, observation, plan, conditions, baseline_records=None):
        output = result.output
        if tool_execution_cancelled():
            output.update(completion_scope="tool_step", observation_status="cancelled")
            return result
        if observation is not None:
            timeout = float(plan.get("timeout_seconds", DEFAULT_ACTION_OBSERVATION_SECONDS))
            remaining = tool_execution_remaining_seconds()
            if remaining is not None:
                timeout = min(timeout, max(0, remaining - 1))
            try:
                if timeout > 0:
                    if conditions:
                        wait = observation.wait_for_landmark(
                            conditions, timeout,
                            allow_preview=not plan.keys() & {"timeout_seconds", "verify_records"},
                        )
                    else:
                        wait = observation.wait_for_snapshot(timeout)
                    async def wait_until_cancelled():
                        task = asyncio.create_task(wait)
                        try:
                            while not tool_execution_cancelled():
                                done, _ = await asyncio.wait({task}, timeout=0.2)
                                if done:
                                    await task
                                    break
                        finally:
                            if not task.done():
                                task.cancel()
                            await asyncio.gather(task, return_exceptions=True)

                    _run(wait_until_cancelled(), timeout_seconds=timeout + 0.1)
            except Exception:
                logger.debug("Could not complete action observation wait", exc_info=True)

        matched = None
        async def evaluate(script):
            nonlocal matched
            if conditions:
                snapshot, matched = await observation.evaluate_snapshot(script, conditions)
                return snapshot
            return await observation.evaluate(script)

        output["completion_scope"] = "tool_step"
        if tool_execution_cancelled():
            output["observation_status"] = "cancelled"
            return result
        if baseline_records is not None:
            capture, landmark = self._capture_verified_action_records(
                observation, conditions, plan["verify_records"], baseline_records)
            if tool_execution_cancelled():
                output["observation_status"] = "cancelled"
                return result
            if capture:
                output.update(page_url=capture["page_url"], verified_pages=[capture],
                    source_record_collections=[{"path": ["verified_pages"], "cardinality": "many",
                                                "identity_fields": ["page_url"], "observed_url_fields": ["page_url"]}],
                    observation_status="completed", network_observation=observation.receipt(),
                    observation_readiness={"verified": True, "matched_condition": landmark,
                                           "supported_parameters": ["ready_selector", "ready_text", "ready_any"]})
                return result
        if plan and plan.get("verify_records"):
            output["verification_status"] = "source_context_or_records_unverified"
        arguments = {"session_id": output["session_id"]}
        if plan is not None and "max_elements" in plan:
            arguments["max_elements"] = plan["max_elements"]
        try:
            captured = self.browser_snapshot(replace(invocation, tool_name="browser_snapshot", arguments=arguments),
                                             prefer_content_controls=True,
                                             evaluate=evaluate if observation is not None else None)
        except Exception as error:
            captured = _fail(invocation, "Could not capture action result.", _browser_failure_output(error))
        finally:
            if plan is not None:
                output["network_observation"] = (observation.receipt() if observation is not None
                                                 else {"status": "unavailable"})
        output["observation_status"] = captured.status
        readiness = {"verified": captured.status == "completed" and matched is not None,
                     "supported_parameters": ["ready_selector", "ready_text", "ready_any"]}
        if readiness["verified"]:
            readiness["matched_condition"] = matched
        elif conditions:
            readiness["reason"] = "source_not_ready"
        output["observation_readiness"] = readiness
        if captured.status == "completed":
            for key in ("snapshot", "page_url", "native_interaction", "text", "url"):
                if key in captured.output:
                    output[key] = captured.output[key]
        else:
            output["observation_failure"] = {key: captured.output[key] for key in
                ("failure_reason", "reason", "requires_user_choice") if key in captured.output}
        return result

    def _read_action_record_baseline(self, observation, verification_args):
        from nullion.browser_verified_records import verified_browser_record_rows
        from nullion.plugins.browser_plugin.browser_reads import LinkSourceRecords, verified_items_script

        try:
            verification = LinkSourceRecords.model_validate(verification_args)
            script = verified_items_script("{}", selector=verification.selector, verification=verification,
                                           check_context=False)
            data = _run(observation.evaluate(script))
            if (isinstance(data, dict) and data.get("verified_records_truncated") is False
                    and isinstance(data.get("verified_records"), list)):
                return verified_browser_record_rows(data["verified_records"], verification.fields)
        except Exception:
            logger.debug("Could not capture the initial browser records", exc_info=True)
        return None

    def _capture_verified_action_records(self, observation, conditions, verification_args, baseline_records):
        from nullion.browser_verified_records import verified_browser_record_rows, verified_page_capture
        from nullion.plugins.browser_plugin.browser_reads import LinkSourceRecords, verified_items_script

        try:
            verification = LinkSourceRecords.model_validate(verification_args)
            script = verified_items_script("{}", selector=verification.selector, verification=verification)
            data, landmark = _run(observation.evaluate_snapshot(f"({script})()", conditions))
            if landmark and isinstance(data, dict) and self._policy.is_allowed(data["url"]):
                current_rows = verified_browser_record_rows(data.get("verified_records") or (),
                                                             verification.fields)
                fresh_rows = [row for row in current_rows if row not in baseline_records]
                capture = verified_page_capture(page_url=data["url"], capture_time=time.time(),
                    context=data.get("verified_context"), rows=fresh_rows,
                    fields=verification.fields)
                return capture, landmark
        except Exception:
            logger.debug("Could not verify rows after the browser action", exc_info=True)
        return None, None

    @_serialized_browser_operation
    def browser_snapshot(self, invocation: ToolInvocation, *, preserve_unready=False,
                         prefer_content_controls=False, evaluate=None) -> ToolResult:
        session_id = self._session_id(invocation)
        self._remember_session(invocation, session_id)
        max_elements = int(invocation.arguments.get("max_elements") or 120)
        if max_elements < 1:
            return _fail(invocation, "max_elements must be at least 1")
        max_elements = min(max_elements, 250)
        requested_url = invocation.arguments.get("url")
        supplied = (invocation.flow_context or {}).get("_runtime_supplied_sessions")
        if supplied is not None and not requested_url and (not isinstance(supplied, dict) or session_id not in supplied):
            return _supplied_read_failure(invocation, session_id)
        if requested_url:
            if not isinstance(requested_url, str) or urlparse(requested_url).scheme not in {"http", "https"}:
                return _fail(invocation, "Control capture requires an HTTP or HTTPS URL.",
                             {"reason": "invalid_tool_arguments"})
            navigation = self.browser_navigate(replace(invocation, tool_name="browser_navigate",
                arguments={"url": requested_url, "session_id": session_id}))
            if navigation.status != "completed":
                return _fail(invocation, navigation.error or "Navigation failed.", navigation.output)
        readiness_requested = bool(invocation.arguments.get("ready_selector") or invocation.arguments.get("ready_text"))
        readiness_verified = readiness_requested
        try:
            try:
                self._wait_for_source_readiness(invocation, session_id, controls=True, observe=evaluate is None)
            except Exception as error:
                # URL-bound capture can still expose the current loading or error
                # state when the requested landmark never became visible.
                if not (requested_url or preserve_unready) or _browser_failure_output(error).get("failure_reason") != "source_timeout":
                    raise
                readiness_verified = False
            selector = invocation.arguments.get('selector')
            script = _browser_snapshot_script(max_elements=max_elements, prefer_content_controls=prefer_content_controls,
                                              scope_selector=selector)
            result = _run(evaluate(script) if evaluate is not None else self._backend.run_js(session_id, script))
            if not isinstance(result, dict):
                return _fail(invocation, "Snapshot returned an invalid result.")
            if supplied is not None:
                from nullion.browser_capture_contract import supplied_page_matches

                expected = requested_url or supplied[session_id]
                if not supplied_page_matches(expected, result.get("url")):
                    return _supplied_read_failure(invocation, session_id)
                result.pop("embedded_documents", None)
            if result.get('scope_found') is False:
                return _fail(invocation, 'Control capture requires one visible region.', {
                    'reason': result['scope_reason'], 'page_url': result.get('url'), 'session_id': session_id,
                    'recovery': {'kind': 'correct_arguments', 'retry_tool_name': 'browser_snapshot'}})
            from .crawl4ai_records import parse_snapshot_headings

            parse_snapshot_headings(result)
            if "embedded_documents" in result:
                documents = [document for document in result.pop("embedded_documents")
                             if self._policy.is_allowed(document["url"])]
                if documents:
                    result["embedded_documents"] = documents
            # This URL is returned by our fixed snapshot script, alongside the
            # actual captured controls. It is already a native page observation.
            page_url = result.get("url")
            if isinstance(page_url,str) and urlparse(page_url).scheme in {"http","https"}:
                self._read_first_policy.remember(invocation,page_url)
                excerpt = result.get("page_text_excerpt")
                if isinstance(excerpt, str) and excerpt.strip():
                    self._read_first_policy.remember_input_excerpt(invocation, page_url, excerpt)
            output = {"snapshot": result, "session_id": session_id,
                **({"navigated": True} if requested_url else {}),
                **({"page_url":page_url} if isinstance(page_url,str) else {}),
                "observation_readiness": {"verified": readiness_verified, "supported_parameters": ["ready_selector", "ready_text"],
                    **({"reason": "source_not_ready"} if readiness_requested and not readiness_verified else {})},
                **({"observation_setup": self._source_replay_recipe(invocation, session_id, page_url)}
                   if isinstance(page_url, str) and urlparse(page_url).scheme in {"http", "https"} else {})}
            if prefer_content_controls:
                from nullion.browser_capture_contract import native_control_tools

                actions = {}
                for item in result.get("elements", ()):
                    actions.update(native_control_tools(item))
                output["native_interaction"] = {"session_id": session_id, "action_tools": actions}
                if data_rows := result.get("visible_data_rows"):
                    output.update(text="\n".join(data_rows), url=page_url)
            return _ok(invocation, output)
        except Exception as e:
            return _fail(invocation, f"Snapshot failed: {e}", _browser_failure_output(e))

    @_serialized_browser_operation
    def browser_extract_items(self, invocation: ToolInvocation) -> ToolResult:
        session_id = self._session_id(invocation)
        self._remember_session(invocation, session_id)
        try:
            max_items = int(invocation.arguments.get("max_items") or 30)
        except (TypeError, ValueError):
            return _fail(invocation, "max_items must be an integer")
        max_items = max(1, min(max_items, 100))
        selector = invocation.arguments.get("selector")
        if selector is not None and not isinstance(selector, str):
            return _fail(invocation, "selector must be a string")
        section_heading = invocation.arguments.get("section_heading")
        if section_heading is not None and (not isinstance(section_heading, str) or not section_heading.strip()):
            return _fail(invocation, "section_heading must be a nonempty visible heading")
        fields = invocation.arguments.get("fields")
        if fields is not None and (not isinstance(fields, list) or not fields
                or not all(isinstance(field, str) and field in BROWSER_ITEM_FIELDS for field in fields)):
            return _fail(invocation, "Choose registered item fields to return.", {
                "reason": "invalid_tool_arguments", "recovery": {"kind": "correct_arguments",
                    "retry_tool_name": invocation.tool_name,
                    "argument_constraints": {"fields": {"type": "array", "minItems": 1,
                        "items": {"type": "string", "enum": list(BROWSER_ITEM_FIELDS)}}}}})
        from pydantic import ValidationError
        from .crawl4ai_records import (
            RenderedItemSchema, extract_item_schema, item_schema_snapshot, read_semantic_listing, remember_listing_layout,
        )

        try:
            schema = (RenderedItemSchema.model_validate(raw_schema)
                      if (raw_schema := invocation.arguments.get("item_schema")) is not None else None)
        except ValidationError:
            return _fail(invocation, "Use observed row and field selectors for item_schema.")
        if schema is not None and section_heading is not None:
            return _fail(invocation, "Use an observed CSS selector to scope a structured item schema.")
        try:
            self._wait_for_source_readiness(invocation, session_id)
            scope = selector.strip() if selector else None
            script = (item_schema_snapshot(schema, scope, max_items) if schema else
                      _browser_extract_items_script(max_items=max_items, selector=scope, section_heading=section_heading))
            allow_private = _principal_allows_private_host_navigation(invocation.principal_id)
            requested = frozenset(fields or ())
            semantic = False
            if schema is None and section_heading is None and requested and requested <= {
                "title", "url", "canonical_url", "date_time", "venue",
            }:
                result, semantic = _run(read_semantic_listing(
                    lambda read_script: self._backend.run_js(session_id, read_script), script, self._policy,
                    selector=scope, limit=max_items, allow_private=allow_private, required_fields=requested,
                ))
            else:
                result = _run(self._backend.run_js(session_id, script))
            if schema:
                result = extract_item_schema(result, self._policy, allow_private=allow_private)
                if isinstance(result, dict):
                    remember_listing_layout(invocation.principal_id, result.get("url"), scope, schema, result, max_items)
            if not isinstance(result, dict):
                return _fail(invocation, "Item extraction returned an invalid result.")
            coverage = result.get("coverage")
            if isinstance(coverage, dict) and coverage.get("scope_found") is False:
                return _fail(invocation, "The selected item region was not found or visible; inspect the page and repair the selector.",
                             {"reason": "tool_precondition_unmet", "failure_reason": "source_scope_missing", "session_id": session_id,
                              "page_url": result.get("url"),
                              "observation_setup_required": result.get("url") == "about:blank",
                              "recovery": {"kind": "repair_precondition", "retry_tool_name": invocation.tool_name,
                                           "required_tool_names": ["browser_snapshot", "browser_extract_text"],
                                           "precondition": {"kind": "visible_source_region", "session_id": session_id,
                                               "available_scopes": coverage.get("available_scopes", [])},
                                           "next_action": "inspect_page_and_correct_source_scope"}})
            items = result.get("items")
            if not isinstance(items, list):
                return _fail(invocation, "Item extraction returned no item list.")
            # A complete, nonempty collection in an explicitly selected visible
            # region supplies its own readiness evidence on every repeat. An
            # empty region may still be loading and needs a separate landmark.
            has_ready_collection = (
                bool(scope or section_heading or schema)
                and isinstance(coverage, dict)
                and coverage.get("scope_found") is True
                and coverage.get("truncated") is False
                and coverage.get("candidate_count") == coverage.get("returned_count") == len(items)
                and bool(items)
            )
            selected = None if fields is None else set(fields)
            if selected is not None:
                # Keep a stable observed identity for tracker deduplication and alerts.
                if _is_live_observation(invocation) and selected.isdisjoint(("canonical_url", "url")):
                    selected.add("canonical_url")
                selected.update(("source_index", "section_id", "additional_sections"))
                # Keep the native URL pointer for evidence on the same row.
                # A different canonical destination is never an observed alias.
                items = [{key: value for key, value in item.items()
                          if key in selected or (key == "url" and "canonical_url" in selected
                                                and value and value == item.get("canonical_url"))}
                         for item in items if isinstance(item, dict)]
            identity_fields = [field for field in ("title", "url", "canonical_url")
                               if selected is None or field in selected]
            change_fields = _listing_change_fields(items, identity_fields)
            page = {
                "url": result.get("url"),
                "title": result.get("title"),
            }
            if page["url"]:
                items = [{**item, "source_page_url": page["url"]} for item in items if isinstance(item, dict)]
            output: dict[str, object] = {
                "page": page,
                "items": items,
                "item_count": len(items),
                **({"listing_schema_status": "semantic"} if semantic else {}),
                # The adapter records the actual rendered URL, never a model
                # guess. The background runner validates this declared READ
                # prerequisite and uses its own persistent tab/profile.
                **({"observation_setup": self._source_replay_recipe(invocation, session_id, page["url"])}
                   if isinstance(page["url"], str) and page["url"].startswith(("https://", "http://")) else {}),
                "observation_readiness": {
                    "verified": has_ready_collection or bool(
                        invocation.arguments.get("ready_selector") or invocation.arguments.get("ready_text")
                    ),
                    "supported_parameters": ["ready_selector", "ready_text"],
                },
                "source_record_collections": [{"path": ["items"],
                    "identity_fields": identity_fields,
                    "context_fields": ["title", "price_text", "numeric_snippets", "date_time", "venue", "url"],
                    "change_identity_fields": change_fields, "cardinality": "many"}],
                "session_id": session_id,
                **({"result_kind": "browser_item_collection", "coverage": coverage}
                   if isinstance(coverage, dict) else {}),
            }
            if assertion := self._current_page_assertion(invocation, session_id):
                output["page_state_assertion"] = assertion
            return _ok(invocation, output)
        except Exception as e:
            return self._source_read_failure(invocation, session_id, "Item extraction", e)

    @_serialized_browser_operation
    def browser_extract_detail(self, invocation: ToolInvocation) -> ToolResult:
        from pydantic import ValidationError

        from .crawl4ai_records import RenderedDetailSchema, item_schema_snapshot, rendered_detail_record

        selector = invocation.arguments.get("selector")
        if selector is not None and not isinstance(selector, str):
            return _fail(invocation, "selector must be a string")
        normalized_selector = selector.strip() if isinstance(selector, str) and selector.strip() else None
        session_id = self._session_id(invocation)
        self._remember_session(invocation, session_id)
        if normalized_selector is None:
            normalized_selector = self._remembered_page_assertion_selector(invocation, session_id)
        try:
            schema = (RenderedDetailSchema.model_validate(raw_schema)
                      if (raw_schema := invocation.arguments.get("detail_schema")) is not None else None)
        except ValidationError:
            return _fail(invocation, "Use an observed detail region and title selector for detail_schema.")
        try:
            self._wait_for_source_readiness(invocation, session_id)
            if schema is not None:
                capture = _run(self._backend.run_js(session_id, item_schema_snapshot(schema, normalized_selector, 1)))
                allow_private = _principal_allows_private_host_navigation(invocation.principal_id)
                detail = rendered_detail_record(capture, self._policy, allow_private=allow_private)
                if detail is None:
                    page_url = capture.get("url") if isinstance(capture, dict) else None
                    return _fail(invocation, "The observed selectors did not identify exactly one visible titled record.",
                        {"failure_reason": "source_scope_missing", "page_url": page_url,
                         "session_id": session_id, "observation_setup_required": page_url == "about:blank"})
                extraction = {
                    "schema_version": _BROWSER_DOM_DETAIL_SCHEMA_VERSION,
                    "kind": _BROWSER_DOM_DETAIL_KIND, "origin": _BROWSER_DOM_DETAIL_ORIGIN,
                    "session_id": session_id, "selector": normalized_selector or schema.row_selector,
                    **{key: detail[key] for key in ("record_scope", "page", "record", "coverage")},
                    "source_record_collections": [{"path": ["record"], "cardinality": "one",
                                                   "identity_fields": ["title", "url"]}],
                }
            else:
                extraction = self._runtime_dom_detail_extraction(
                    session_id, selector=normalized_selector, match_document_title=True,
                    allow_private=_principal_allows_private_host_navigation(invocation.principal_id),
                )
            if extraction is None:
                return _fail(
                    invocation,
                    "The current page did not expose a substantive detail record in the selected DOM scope.",
                    {"session_id": session_id, "page_state_preserved": True},
                )
            output = dict(extraction)
            if assertion := self._current_page_assertion(invocation, session_id):
                output["page_state_assertion"] = assertion
            return _ok(invocation, output)
        except Exception as e:
            return _fail(invocation, f"Detail extraction failed: {e}", _browser_failure_output(e))

    @_serialized_browser_operation
    def browser_click_id(self, invocation: ToolInvocation) -> ToolResult:
        element_id = str(invocation.arguments.get("element_id") or "").strip()
        if not element_id:
            return _fail(invocation, "Missing required argument: element_id")
        session_id = self._session_id(invocation)
        self._remember_session(invocation, session_id)
        return self._perform_browser_action(invocation, session_id, self._click_id, element_id)

    def _click_id(self, invocation, session_id, element_id, observation):
        try:
            script = _browser_click_id_script(element_id)
            result = _run(observation.evaluate(script) if observation is not None
                          else self._backend.run_js(session_id, script), timeout_seconds=10)
            if isinstance(result, str):
                result = json.loads(result)
            if not isinstance(result, dict) or not result.get("ok"):
                reason = result.get("reason") if isinstance(result, dict) else "invalid_result"
                if reason == "control_changed":
                    return _interrupted_control(invocation, session_id, result)
                if reason in {"element_not_found", "element_disabled"}:
                    return _fail(invocation, f"Click failed: {reason}", {
                        **self._control_refresh(invocation, reason, {session_id}),
                        "session_id": session_id, "target": {"element_id": element_id},
                    })
                return _fail(invocation, f"Click failed: {reason}")
            output: dict[str, object] = {
                "result": result,
                "clicked": element_id,
                "session_id": session_id,
            }
            return _ok(invocation, output)
        except Exception as e:
            return _fail(invocation, f"Click failed: {e}", _browser_failure_output(e))

    @_serialized_browser_operation
    def browser_type_id(self, invocation: ToolInvocation) -> ToolResult:
        element_id = str(invocation.arguments.get("element_id") or "").strip()
        text = str(invocation.arguments.get("text") or "")
        clear = bool(invocation.arguments.get("clear", True))
        if not element_id:
            return _fail(invocation, "Missing required argument: element_id")
        session_id = self._session_id(invocation)
        self._remember_session(invocation, session_id)
        self._field_will_change(invocation)
        steps = list(self._page_steps.get(session_id, ()))
        self._remember_step(session_id, None)
        try:
            result = _run(self._backend.run_js(session_id, _browser_type_id_script(element_id, text, clear=clear)))
            if not (isinstance(result, dict) and result.get("ok") and result.get("verified")):
                # A detached control, or one that rejected input, must never
                # cause a second write to a different field with the same label.
                executed = isinstance(result, dict) and result.get("ok") is True
                reason = ("field value did not verify after input" if executed else
                          result.get("reason", "invalid_result") if isinstance(result, dict) else "invalid_result")
                output = self._field_failure_output(session_id=session_id,
                    target={"element_id": element_id}, text=text, error=reason)
                if executed:
                    output.update(executed=True, result=result, recovery={
                        "kind": "inspect_current_state", "tool_names": ["browser_snapshot"],
                        "next_step": "Inspect the field in the same tab before changing it again.",
                    })
                elif reason in {"element_disabled", "element_not_found", "element_not_editable", "element_not_visible"}:
                    output.update(self._control_refresh(invocation, reason, {session_id}))
                    self._page_steps[session_id] = steps  # Nothing was typed.
                return _fail(invocation, f"Type failed: {reason}", output)
            return _ok(invocation, {"result": result, "typed": len(text), "session_id": session_id})
        except Exception as e:
            return _fail(
                invocation,
                f"Type failed: {e}",
                self._field_failure_output(
                    session_id=session_id,
                    target={"element_id": element_id},
                    text=text,
                    error=e,
                ),
            )

    @_serialized_browser_operation
    def browser_select_combobox(self, invocation: ToolInvocation) -> ToolResult:
        query = str(invocation.arguments.get("query") or "").strip()
        expected_text = str(invocation.arguments.get("expected_text") or query).strip()
        element_id = str(invocation.arguments.get("element_id") or "").strip() or None
        label = str(invocation.arguments.get("label") or "").strip() or None
        placeholder = str(invocation.arguments.get("placeholder") or "").strip() or None
        name = str(invocation.arguments.get("name") or "").strip() or None
        if not query:
            return _fail(invocation, "Missing required argument: query")
        if not (element_id or label or placeholder or name):
            return _fail(invocation, "Missing target: provide element_id, label, placeholder, or name")
        session_id = self._session_id(invocation)
        self._remember_session(invocation, session_id)
        script = _browser_select_combobox_script(
            query=query,
            expected_text=expected_text,
            element_id=element_id,
            label=label,
            placeholder=placeholder,
            name=name,
        )
        return self._perform_browser_action(invocation, session_id, self._select_combobox, script)

    def _select_combobox(self, invocation, session_id, script, observation):
        try:
            async def select():
                native = getattr(self._backend, "select_native_option", None)
                element_id = str(invocation.arguments.get("element_id") or "").strip()
                if callable(native) and element_id:
                    expected = str(invocation.arguments.get("expected_text") or invocation.arguments.get("query") or "").strip()
                    result = await native(session_id, element_id, expected, page=getattr(observation, "page", None))
                    if result is not None:
                        return result
                if observation is not None:
                    return await observation.evaluate(script)
                return await self._backend.run_js(session_id, script)

            result = _run(select(), timeout_seconds=15)
            selection_id = hashlib.sha256(json.dumps([
                str(invocation.arguments.get(key) or "").strip()
                for key in ("element_id", "label", "placeholder", "name", "query", "expected_text")
            ]).encode()).hexdigest()
            if not isinstance(result, dict) or not result.get("ok"):
                reason = result.get("reason") if isinstance(result, dict) else "invalid_result"
                output = {"result": result, "session_id": session_id} if isinstance(result, dict) else {"session_id": session_id}
                if reason == "control_changed":
                    return _interrupted_control(invocation, session_id, result)
                if reason in {"combobox_not_found", "ambiguous_combobox"}:
                    output.update(self._control_refresh(invocation, reason, self._issued_sessions(invocation) | {session_id}),
                                  option_activated=False, selection_id=selection_id)
                elif reason in {"combobox_input_unavailable", "ambiguous_combobox_input", "no_compatible_option", "ambiguous_option"}:
                    output.update(reason=reason, option_activated=False,
                        recovery={"kind": "inspect_current_state", "tool_names": ["browser_snapshot", "browser_run_task"],
                                  "next_step": "Inspect the same tab for the editable field or a visible option. "
                                               "Use its observed element_id or exact role and name; preserve the current session."})
                return ToolResult(
                    invocation_id=invocation.invocation_id,
                    tool_name=invocation.tool_name,
                    status="failed",
                    output=output,
                    error=f"Combobox selection failed: {reason}",
                )
            if not result.get("verified"):
                if result.get("option_activated") is True:
                    # A widget may clear or replace the input after activation.
                    # Keep the action receipt and observe the same tab once.
                    return _ok(invocation, {
                        "result": result, "session_id": session_id, "selection_status": "option_activated",
                    })
                return ToolResult(
                    invocation_id=invocation.invocation_id,
                    tool_name=invocation.tool_name,
                    status="failed",
                    output={"result": result, "session_id": session_id, "reason": "combobox_commit_unverified",
                            "recovery": {"kind": "inspect_current_state", "tool_names": ["browser_snapshot", "browser_run_task"],
                                         "next_step": "Inspect the committed value. If the requested live result still "
                                                      "needs the form, scope browser_run_task as a required adaptive "
                                                      "interaction instead of substituting generic listings."}},
                    error="Combobox selection failed: selected value did not verify",
                )
            return _ok(invocation,
                {"result": result, "selected": result.get("selected_text"), "session_id": session_id,
                 "selection_id": selection_id})
        except Exception as e:
            return _fail(invocation, f"Combobox selection failed: {e}", _browser_failure_output(e))

    @_serialized_browser_operation
    def browser_extract_text(self, invocation: ToolInvocation) -> ToolResult:
        selector = invocation.arguments.get("selector") or None
        row_selector = invocation.arguments.get("row_selector")
        session_id = self._session_id(invocation)
        supplied = (invocation.flow_context or {}).get("_runtime_supplied_sessions")
        if supplied is not None and (not isinstance(supplied, dict) or session_id not in supplied):
            return _supplied_read_failure(invocation, session_id)
        self._remember_session(invocation, session_id)
        try:
            # An observed, model-selected readiness criterion is replayed by
            # background reads too. No site names, text inference or fixed sleep.
            self._wait_for_source_readiness(invocation, session_id)
            capture = None
            if row_selector:
                from nullion.plugins.browser_plugin.browser_reads import rendered_control_rows_script
                from .crawl4ai_records import parse_control_rows

                capture = parse_control_rows(_run(self._backend.run_js(
                    session_id, rendered_control_rows_script(selector, row_selector)), timeout_seconds=4))
                if not isinstance(capture, dict) or not capture.get('url', '').startswith(('https://', 'http://')):
                    return _fail(invocation, 'The scoped row container was not visible.', {
                        'reason': 'source_not_ready', 'session_id': session_id,
                    })
            else:
                from .browser_reads import _parse_captured_listings, text_links_script
                from .crawl4ai_records import parse_page_references

                scoped_read = getattr(self._backend, "capture_text_scope", None)
                try:
                    script = text_links_script(selector, capture_text=True, capture_sections=True,
                        include_links=invocation.arguments.get('include_links', True))
                    if selector and callable(scoped_read):
                        capture = _run(scoped_read(session_id, selector, script))
                    else:
                        capture = _run(self._backend.run_js(session_id, script))
                except Exception:
                    if selector and callable(scoped_read):
                        raise
                    # Legacy backends can still provide text without provenance.
                    capture = None
                if isinstance(capture, dict):
                    if capture.get("text_visible") is False or (capture.get("link_coverage") or {}).get("scope_found") is False:
                        return _fail(invocation, "The selected text is not visible.",
                                     {"reason": "source_not_ready", "session_id": session_id})
                    try:
                        parse_page_references(capture)
                        _parse_captured_listings(capture, capture.get("url"))
                    except Exception:
                        # Optional metadata cannot invalidate the same native read.
                        for key in ("reference_markup", "heading_coverage", "link_coverage"):
                            capture.pop(key, None)
            captured_text = capture.get('text') if isinstance(capture, dict) else None
            captured_url = capture.get('url') if isinstance(capture, dict) else None
            has_source = (isinstance(captured_text, str) and isinstance(captured_url, str)
                          and captured_url.startswith(('http://', 'https://')))
            if supplied is not None:
                from nullion.browser_capture_contract import supplied_page_matches

                if not has_source or not supplied_page_matches(supplied[session_id], captured_url):
                    return _supplied_read_failure(invocation, session_id)
            if (invocation.flow_context or {}).get('flow_kind') == 'live_tracker' and not has_source:
                return _fail(invocation, 'The browser could not verify which page produced the text.', {
                    'reason': 'source_replay_required', 'failure_reason': 'source_replay_required',
                    'session_id': session_id,
                })
            text = captured_text if isinstance(captured_text, str) else _run(self._backend.extract_text(session_id, selector))
            output: dict[str, object] = {
                "text": text,
                "length": len(text),
                "selector": selector,
                "session_id": session_id,
                **self._connection_notice_output(),
            }
            if assertion := self._current_page_assertion(invocation, session_id):
                output["page_state_assertion"] = assertion
            if isinstance(captured_text, str) and isinstance(captured_url, str) and captured_url.startswith("file:"):
                output["page_url"] = captured_url
            if has_source:
                output.update(result_kind='browser_rendered_text', page_url=captured_url)
                if capture.get('text_visible') is True or row_selector:
                    output['rendered_text_verified'] = True
                if row_selector:
                    output.update(rows=capture['rows'], row_selector=row_selector, row_coverage=capture['row_coverage'])
                else:
                    _project_text_capture_metadata(output, capture,
                        include_links=invocation.arguments.get("include_links", True))
            return _ok(invocation, output)
        except Exception as e:
            return self._source_read_failure(invocation, session_id, "Text extraction", e)

    @_serialized_browser_operation
    def browser_screenshot(self, invocation: ToolInvocation) -> ToolResult:
        session_id = self._session_id(invocation)
        supplied = (invocation.flow_context or {}).get("_runtime_supplied_sessions")
        if supplied is not None and (not isinstance(supplied, dict) or session_id not in supplied):
            return _fail(invocation, "Navigate to the supplied page before capturing it.", {
                "reason": "outside_supplied_sources", "executed": False,
                "recovery": {"kind": "repair_precondition", "required_tool_names": ["browser_navigate"],
                             "retry_tool_name": "browser_screenshot"},
            })
        self._remember_session(invocation, session_id)
        mode = str(invocation.arguments.get("mode") or "auto").strip().lower()
        if mode not in {"auto", "viewport", "full_page"}:
            return _fail(invocation, "mode must be one of: auto, viewport, full_page", {
                "reason": "invalid_tool_arguments", "session_id": session_id,
                "recovery": {"kind": "correct_arguments", "retry_tool_name": invocation.tool_name,
                             "argument_constraints": {"mode": {"enum": ["auto", "viewport", "full_page"]}}},
            })
        requested_mode = mode
        extent = (invocation.flow_context or {}).get("_runtime_browser_capture_extent")
        if isinstance(extent, str) and extent in {"viewport", "full_page"}:
            mode = extent
        elif extent == "auto" and mode == "full_page":
            # A capture argument cannot widen the already selected request.
            # Backend auto preserves complete local rendered documents while
            # ordinary HTTP(S) pages remain the visible viewport.
            mode = "auto"
        try:
            screenshot = _run(self._backend.screenshot(session_id, mode=mode))
            if supplied is not None:
                from nullion.browser_capture_contract import captured_supplied_page

                if not captured_supplied_page(supplied[session_id], screenshot):
                    return _fail(invocation, "The active page changed. No screenshot was saved.", {
                        "reason": "outside_supplied_sources", "session_id": session_id,
                        "recovery": {"kind": "repair_precondition", "required_tool_names": ["browser_navigate"],
                                     "retry_tool_name": "browser_screenshot"},
                    })
            if isinstance(screenshot, BrowserScreenshotResult):
                if screenshot.page_url == "about:blank" and screenshot.has_document_content is not True:
                    return _fail(
                        invocation,
                        "Screenshot session has no loaded page. Navigate in this session before capturing it.",
                        {
                            "reason": "tool_precondition_unmet", "session_id": session_id,
                            "page_url": screenshot.page_url,
                            "recovery": {
                                "kind": "repair_precondition", "retry_tool_name": invocation.tool_name,
                                "required_tool_names": ["browser_navigate"],
                                "retry_arguments": {"session_id": session_id, "mode": mode},
                                "precondition": {"kind": "loaded_page", "session_id": session_id},
                            },
                        },
                    )
                png_bytes = screenshot.data
                screenshot_metadata = {
                    "mode": screenshot.mode,
                    "requested_mode": screenshot.requested_mode,
                    "page_url": screenshot.page_url,
                    "page_title": screenshot.page_title,
                    "viewport_width": screenshot.viewport_width,
                    "viewport_height": screenshot.viewport_height,
                    "document_width": screenshot.document_width,
                    "document_height": screenshot.document_height,
                    "is_clipped": screenshot.is_clipped,
                    **({"has_document_content": screenshot.has_document_content}
                       if screenshot.has_document_content is not None else {}),
                }
            else:
                png_bytes = screenshot
                screenshot_metadata = {
                    "mode": mode,
                    "requested_mode": mode,
                    "is_clipped": False,
                }
            screenshot_metadata["requested_mode"] = requested_mode
            screenshot_metadata["effective_requested_mode"] = mode
            if isinstance(extent, str) and extent in {"auto", "viewport", "full_page"}:
                screenshot_metadata["capture_extent_contract"] = extent
            if requested_mode != mode:
                screenshot_metadata["capture_mode_adjustment_reason"] = "structured_capture_extent"
            if not png_bytes:
                return _fail(invocation, "Screenshot returned no image data.")
            from nullion.browser_capture_contract import capture_pixels_required, screenshot_has_source_pixels

            captured_url = screenshot_metadata.get("page_url")
            if capture_pixels_required(captured_url, getattr(screenshot, "has_document_content", None)):
                from io import BytesIO
                from nullion.picture_files import open_picture

                with open_picture(BytesIO(png_bytes)) as image:
                    has_pixels = screenshot_has_source_pixels(image, screenshot_metadata)
                    captured_size = image.size
                pdf_document = urlparse(str(captured_url)).path.lower().endswith(".pdf")
                pdf_url = invocation.arguments.get("pdf_url")
                if not has_pixels and pdf_document and pdf_url == captured_url:
                    # Viewer pixels alone cannot verify a PDF. Fetch only the
                    # exact approved public URL using the pinned resolver.
                    try:
                        from hashlib import sha256
                        from nullion.pdf_preview import render_single_page_pdf_png
                        from nullion.tools import _fetch_web_url_once

                        self._policy.check_url(captured_url)
                        result = _fetch_web_url_once(captured_url, 5, allow_redirects=False)
                        data = result.get("_body_bytes")
                        if (result.get("status_code") == 200 and not result.get("body_truncated")
                                and isinstance(data, bytes)):
                            png_bytes = render_single_page_pdf_png(data, width=captured_size[0], height=captured_size[1])
                            has_pixels = True
                            screenshot_metadata.update(capture_method="pdf_page_render",
                                                       source_pdf_sha256=sha256(data).hexdigest())
                    except Exception:
                        pass
                if not has_pixels:
                    error = ("The PDF document page could not be verified. No image was saved."
                             if pdf_document else "The captured page is visually blank. No image was saved.")
                    return _fail(invocation, error, {
                        "reason": "blank_browser_capture", "session_id": session_id, **screenshot_metadata,
                        **({"recovery": {"kind": "correct_arguments", "retry_tool_name": invocation.tool_name,
                                         "retry_arguments": {"pdf_url": captured_url, "mode": mode, "session_id": session_id},
                                         "argument_constraints": {"pdf_url": {"const": captured_url}}}}
                           if pdf_document and not pdf_url else {}),
                    })
            png_bytes, image_metadata = _resize_browser_screenshot_to_layout_pixels(
                png_bytes,
                mode=str(screenshot_metadata.get("mode") or mode),
                viewport_width=_int_metadata_value(screenshot_metadata, "viewport_width"),
                viewport_height=_int_metadata_value(screenshot_metadata, "viewport_height"),
                document_width=_int_metadata_value(screenshot_metadata, "document_width"),
                document_height=_int_metadata_value(screenshot_metadata, "document_height"),
            )
            from nullion.browser_capture_contract import capture_receipt_matches_extent
            if ("capture_extent_contract" in screenshot_metadata
                    and not capture_receipt_matches_extent(screenshot_metadata, image_size=(
                        image_metadata.get("image_width", 0), image_metadata.get("image_height", 0)))):
                return _fail(invocation, "The browser capture did not match the selected extent.", {
                    "reason": "capture_extent_mismatch", "session_id": session_id,
                    **screenshot_metadata, **image_metadata,
                })
            artifact_path = artifact_path_for_generated_workspace_file(
                principal_id=invocation.principal_id,
                suffix=".png",
                stem="screenshot",
            )
            artifact_path.write_bytes(png_bytes)
            path = str(artifact_path)
            from nullion.artifacts import artifact_output_descriptor, normalize_artifact_extensions
            context = invocation.flow_context or {}
            requested_extensions = set()
            for key in ("artifact_extensions", "required_artifact_extensions", "requested_artifact_extensions"):
                values = context.get(key) or ()
                requested_extensions.update(normalize_artifact_extensions((values,) if isinstance(values, str) else values))
            return _ok(
                invocation,
                {
                    "path": path,
                    "artifact_path": path,
                    "artifact_paths": [path],
                    "artifact_descriptors": [artifact_output_descriptor(path, role="deliverable" if ".png" in requested_extensions else "source", kind="screenshot")],
                    "format": "png",
                    "size_bytes": len(png_bytes),
                    "session_id": session_id,
                    **screenshot_metadata,
                    **image_metadata,
                    **self._connection_notice_output(),
                },
            )
        except Exception as e:
            return _fail(invocation, f"Screenshot failed: {e}", _browser_failure_output(e))

    @_serialized_browser_operation
    def browser_scroll(self, invocation: ToolInvocation) -> ToolResult:
        direction = str(invocation.arguments.get("direction", "down"))
        if direction not in {"up", "down"}:
            return _fail(invocation, "direction must be 'up' or 'down'")
        amount = int(invocation.arguments.get("amount", 500))
        session_id = self._session_id(invocation)
        self._remember_session(invocation, session_id)
        try:
            _run(self._backend.scroll(session_id, direction, amount))
            return _ok(invocation, {"scrolled": direction, "amount": amount, "session_id": session_id})
        except Exception as e:
            return _fail(invocation, f"Scroll failed: {e}", _browser_failure_output(e))

    @_serialized_browser_operation
    def browser_wait_for(self, invocation: ToolInvocation) -> ToolResult:
        selector = invocation.arguments.get("selector") or None
        url_pattern = invocation.arguments.get("url_pattern") or None
        text = invocation.arguments.get("text") or None
        timeout = float(invocation.arguments.get("timeout", 10.0))
        if not selector and not url_pattern and not text:
            return _fail(invocation, "Provide selector, url_pattern, or text", {
                "reason": "invalid_tool_arguments", "session_id": self._session_id(invocation),
                "recovery": {"kind": "correct_arguments", "retry_tool_name": invocation.tool_name,
                             "argument_constraints": {"at_least_one": ["selector", "url_pattern", "text"]}},
            })
        session_id = self._session_id(invocation)
        self._remember_session(invocation, session_id)
        try:
            wait_for = getattr(self._backend, "wait_for")
            try:
                inspect.signature(wait_for).bind(session_id, selector, url_pattern, text, timeout)
            except TypeError:
                _run(wait_for(session_id, selector, url_pattern, timeout))
            else:
                _run(wait_for(session_id, selector, url_pattern, text, timeout))
            return _ok(invocation, {"waited_for": selector or url_pattern or text, "session_id": session_id})
        except Exception as e:
            return _fail(invocation, f"Wait failed: {e}", {
                "reason": "browser_condition_unmet", "session_id": session_id,
                "page_state_preserved": True,
                "conditions": {"selector": selector, "url_pattern": url_pattern, "text": text},
                "recovery": {"kind": "inspect_page", "retry_tool_name": invocation.tool_name,
                             "required_tool_names": ["browser_snapshot", "browser_extract_text"]},
            })

    @_serialized_browser_operation
    def browser_assert_page_state(self, invocation: ToolInvocation) -> ToolResult:
        raw_required = invocation.arguments.get("required") or invocation.arguments.get("required_text") or []
        raw_forbidden = invocation.arguments.get("forbidden") or invocation.arguments.get("forbidden_text") or []
        required = (
            [raw_required.strip()]
            if isinstance(raw_required, str) and raw_required.strip()
            else [str(item).strip() for item in raw_required if str(item).strip()]
            if not isinstance(raw_required, str)
            else []
        )
        forbidden = (
            [raw_forbidden.strip()]
            if isinstance(raw_forbidden, str) and raw_forbidden.strip()
            else [str(item).strip() for item in raw_forbidden if str(item).strip()]
            if not isinstance(raw_forbidden, str)
            else []
        )
        selector = str(invocation.arguments.get("selector") or "").strip() or None
        if not required and not forbidden:
            return _fail(invocation, "Provide required or forbidden page text/state assertions")
        raw_session_id = str(invocation.arguments.get("session_id", "") or "").strip()
        context = invocation.flow_context if isinstance(invocation.flow_context, dict) else {}
        bound_session_id = str(context.get("browser_session_id") or "").strip()
        has_explicit_session = bool(
            bound_session_id or (raw_session_id and raw_session_id != "default")
        )
        session_id = self._session_id(invocation)
        supplied = context.get("_runtime_supplied_sessions")
        if supplied is not None and (not isinstance(supplied, dict) or session_id not in supplied):
            return _supplied_read_failure(invocation, session_id)
        self._remember_session(invocation, session_id)
        assertion_scope_id = self._page_assertion_scope_id(invocation)
        self._forget_page_assertion_contract(session_id, scope_id=assertion_scope_id)
        try:
            script = _browser_assert_page_state_script(
                required=required,
                forbidden=forbidden,
                selector=selector,
            )
            result = _run(
                self._backend.run_js(
                    session_id,
                    script,
                )
            )
            if supplied is not None:
                from nullion.browser_capture_contract import supplied_page_matches

                # Use the URL returned by the same evaluation as the assertions.
                # Never expose matches or select another tab after a navigation.
                if not isinstance(result, dict) or not supplied_page_matches(supplied[session_id], result.get("url")):
                    return _supplied_read_failure(invocation, session_id)
            if not isinstance(result, dict):
                return _fail(invocation, "Page state assertion returned an invalid result.")
            result = self._canonical_page_assertion_result(
                result,
                required=required,
                forbidden=forbidden,
                selector=selector,
            )
            if not result.get("ok"):
                reason = str(result.get("reason") or "").strip()
                if reason in {"invalid_scope_selector", "scope_not_found"}:
                    return ToolResult(
                        invocation_id=invocation.invocation_id,
                        tool_name=invocation.tool_name,
                        status="failed",
                        output={"result": result, "session_id": session_id, "selector": selector},
                        error=(
                            "Page state assertion scope selector was invalid."
                            if reason == "invalid_scope_selector"
                            else "Page state assertion scope selector did not match an element."
                        ),
                    )
                current_url = str(result.get("url") or "").strip()
                if current_url in {"", "about:blank"}:
                    fallback_session_id = None if has_explicit_session else self._recent_active_session_id(
                        invocation,
                        exclude=session_id,
                    )
                    if fallback_session_id:
                        try:
                            fallback_result = _run(self._backend.run_js(fallback_session_id, script))
                        except Exception:
                            fallback_result = None
                        if isinstance(fallback_result, dict):
                            fallback_result = self._canonical_page_assertion_result(
                                fallback_result,
                                required=required,
                                forbidden=forbidden,
                                selector=selector,
                            )
                            fallback_url = str(fallback_result.get("url") or "").strip()
                            if fallback_result.get("ok") or fallback_url not in {"", "about:blank"}:
                                session_id = fallback_session_id
                                result = fallback_result
                                current_url = fallback_url
                                self._remember_active_session(invocation, session_id)
                                self._forget_page_assertion_contract(
                                    session_id,
                                    scope_id=assertion_scope_id,
                                )
                    if current_url in {"", "about:blank"} and not result.get("ok"):
                        return _fail(
                            invocation,
                            "Browser page is blank; navigate to a source page or search result before asserting visible page state.",
                        )
                if not result.get("ok"):
                    missing = result.get("missing") if isinstance(result.get("missing"), list) else []
                    forbidden_found = (
                        result.get("forbidden_found") if isinstance(result.get("forbidden_found"), list) else []
                    )
                    return _ok(
                        invocation,
                        {
                            "result": result,
                            "verified": False,
                            "missing_required": [
                                str(item.get("expected", "")).strip()
                                for item in missing
                                if isinstance(item, dict) and str(item.get("expected", "")).strip()
                            ],
                            "forbidden_found": [
                                str(item.get("expected") or item.get("match") or "").strip()
                                for item in forbidden_found
                                if isinstance(item, dict)
                                and str(item.get("expected") or item.get("match") or "").strip()
                            ],
                            "session_id": session_id,
                        },
                    )
            self._remember_page_assertion_contract(
                invocation,
                session_id,
                required=required,
                forbidden=forbidden,
                selector=selector,
            )
            return _ok(invocation, {"result": result, "verified": True, "session_id": session_id})
        except Exception as e:
            return _fail(invocation, f"Page state assertion failed: {e}", _browser_failure_output(e))

    @_serialized_browser_operation
    def browser_find(self, invocation: ToolInvocation) -> ToolResult:
        selector = invocation.arguments.get("selector", "")
        if not selector:
            return _fail(invocation, "Missing required argument: selector")
        session_id = self._session_id(invocation)
        self._remember_session(invocation, session_id)
        try:
            elements = _run(self._backend.find(session_id, str(selector)))
            matches_truncated = any(row.get('matches_truncated') is True for row in elements)
            complete = (False if matches_truncated or any(row.get('text_truncated') is True for row in elements)
                else True if all(row.get('text_truncated') is False for row in elements) else None)
            return _ok(invocation, {"elements": elements, "count": len(elements), "session_id": session_id,
                "total_matches": elements[0].get('total_matches') if elements else 0,
                "observation_coverage": {"complete": complete, "kind": "element_label_preview",
                    "reason": 'element_matches_truncated' if matches_truncated else "text_preview_truncated" if complete is False else None}})
        except Exception as e:
            return _fail(invocation, f"Find failed: {e}", _browser_failure_output(e))

    @_serialized_browser_operation
    def browser_run_js(self, invocation: ToolInvocation) -> ToolResult:
        script = invocation.arguments.get("script", "")
        if not script:
            return _fail(invocation, "Missing required argument: script")
        session_id = self._session_id(invocation)
        self._remember_session(invocation, session_id)
        if isinstance(stop := self._details_on_page(invocation, session_id, None, ()), ToolResult):
            return stop
        return self._watched_press(invocation, session_id, lambda: self._run_page_script(invocation, session_id, script), script=True)

    def _run_page_script(self, invocation, session_id, script):
        try:
            script_text = str(script)
            identity = None
            if invocation.arguments.get("capture_page_identity") is True:
                try:
                    identity = _run(self._backend.run_js(session_id, "() => ({title: document.title, url: location.href})"),
                                    timeout_seconds=1)
                except Exception:
                    logger.debug("Could not capture the page identity before executing JavaScript", exc_info=True)
            try:
                result = _run(self._backend.run_js(session_id, script_text))
            except Exception as first_exc:
                if "Illegal return statement" not in str(first_exc):
                    raise
                wrapped_script = f"async () => {{\n{script_text}\n}}"
                result = _run(self._backend.run_js(session_id, wrapped_script))
            output: dict[str, object] = {"result": result, "session_id": session_id}
            assertion = self._current_page_assertion(invocation, session_id)
            if assertion:
                output["page_state_assertion"] = assertion
            if (isinstance(identity, dict) and isinstance(identity.get("title"), str)
                    and isinstance(identity.get("url"), str)):
                output["page_identity"] = {"title": identity["title"], "url": identity["url"]}
            if self._mapping_has_detail_record_shape(result):
                extraction = self._runtime_dom_detail_extraction(
                    session_id,
                    selector=self._assertion_selector(assertion),
                )
                if extraction is not None:
                    # This is a separate runtime-owned observation. Never mark
                    # the arbitrary JavaScript mapping itself as verified.
                    output["detail_extraction"] = extraction
            return _ok(invocation, output)
        except Exception as e:
            if "SyntaxError:" in str(e):
                return _fail(invocation, "The browser reported a JavaScript syntax error. Page changes are unknown.", {
                    "session_id": session_id, "reason": "browser_script_error", "execution_state": "unknown",
                    "recovery": {"kind": "inspect_page", "retry_tool_name": invocation.tool_name,
                        "required_tool_names": ["browser_snapshot"],
                        "instruction": "Inspect this same session with browser_snapshot. Use the resulting native "
                            "controls or extraction tools for the remaining requested work. Do not replay the failed "
                            "script, which may already have changed the page."}})
            return _fail(
                invocation,
                f"JavaScript execution failed: {e}",
                {"session_id": session_id},
            )

    @_serialized_browser_operation
    def browser_close(self, invocation: ToolInvocation) -> ToolResult:
        session_id = self._session_id(invocation)
        supplied = (invocation.flow_context or {}).get("_runtime_supplied_sessions")
        if supplied is not None and (not isinstance(supplied, dict) or session_id not in supplied):
            return _fail(invocation, "That session does not belong to the supplied pages.", {
                "reason": "outside_supplied_sources", "executed": False,
            })
        try:
            closed = _run(self._backend.close_session(session_id))
            self._forget_session(session_id)
            if closed is False:
                return _ok(invocation, {"closed": None, "closed_count": 0, "scope": "session",
                    "reason": "session_not_open"})
            return _ok(invocation, {"closed": session_id, "closed_count": 1, "scope": "session"})
        except Exception as e:
            return _fail(invocation, f"Close failed: {e}", _browser_failure_output(e))
