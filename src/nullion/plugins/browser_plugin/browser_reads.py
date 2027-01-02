"""Read-only page batches in the configured browser, without an inner model loop."""
from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import logging
import time
from collections import Counter, defaultdict
from contextlib import AsyncExitStack, nullcontext, suppress
from dataclasses import dataclass, replace
from functools import lru_cache
from string import Template
from typing import Annotated, Literal, TypedDict
from urllib.parse import urlsplit
from uuid import uuid4

from langgraph.runtime import Runtime
from pydantic import BaseModel, ConfigDict, Field, StrictBool, StringConstraints, ValidationError, ValidationInfo, field_validator, model_validator

from .browser_observation import DOCUMENT_READY_SECONDS, SET_ASIDE, VISIBLE_TEXT_PREDICATE
from .crawl4ai_records import (
    CAPTURE_TIMES, RenderedDetailSchema, RenderedItemSchema, extract_item_schema, item_schema_snapshot, listing_layout_matches,
    parse_linked_listing, parse_page_references, read_semantic_listing, recall_detail_layout,
    recall_listing_layout, remember_detail_layout, remember_listing_layout,
    read_semantic_detail, rendered_detail_record,
    virtual_items_snapshot, extract_virtual_items,
)

logger = logging.getLogger(__name__)


def rendered_control_rows_script(selector, row_selector):
    """Capture row labels and their associated controls in one native read."""
    args = json.dumps({"selector": selector or "body", "rowSelector": row_selector})
    return """() => {
        CAPTURE_TIMES
        const {selector, rowSelector} = OPTIONS;
        const visible = element => !element.closest('[aria-hidden="true"],[hidden],[inert]')
            && Array.from(element.getClientRects()).some(rect => rect.width > 0 && rect.height > 0)
            && (element.checkVisibility
                ? element.checkVisibility({opacityProperty: true, visibilityProperty: true})
                : getComputedStyle(element).visibility === 'visible');
        const root = document.querySelector(selector);
        if (!root || !visible(root)) return null;
        const text = node => (node.innerText || '').replace(/\\s+/g, ' ').trim();
        const controlSelector = 'button,input:not([type="hidden"]),select,a[href],[role="button"],[role="radio"],[role="checkbox"]';
        const matchingRows = Array.from(root.querySelectorAll(rowSelector)).filter(visible);
        const owners = new Set(matchingRows);
        let complete = matchingRows.length <= 25;
        const rows = document.createElement('div');
        for (const row of matchingRows.slice(0, 25)) {
            const controls = Array.from(row.querySelectorAll(controlSelector))
                .filter(control => visible(control) || Array.from(control.labels || []).some(visible));
            const rowText = text(row);
            if (rowText.length > 800 || controls.length > 8) complete = false;
            const record = rows.appendChild(document.createElement('article'));
            record.setAttribute('data-text', rowText.slice(0, 800));
            const times = capturedTimes(row, visible, {owners}).timestamps;
            if (times) record.setAttribute('data-captured_times', JSON.stringify(times));
            for (const control of controls.slice(0, 8)) {
                const label = (control.getAttribute('aria-label') || Array.from(control.labels || [])
                    .filter(visible).map(text).join(' ') || text(control) || control.getAttribute('title') || '').trim();
                if (label.length > 150) complete = false;
                const item = record.appendChild(document.createElement('span'));
                item.dataset.kind = control.getAttribute('role') || control.type || control.localName;
                item.dataset.label = label.slice(0, 150);
                item.dataset.enabled = !control.matches(':disabled') && !control.closest('[aria-disabled="true"],[inert]');
                item.dataset.selected = control.checked === true || control.getAttribute('aria-checked') === 'true';
            }
        }
        return {text: root.innerText, url: location.href, row_markup: rows.innerHTML, row_coverage: {complete, visible_rows: matchingRows.length}};
    }""".replace('CAPTURE_TIMES', CAPTURE_TIMES).replace('OPTIONS', args)


PAGE_READ_BUDGET_SECONDS = 35
PAGE_READ_TIMEOUT_SECONDS = 45
# A browser that has to start first gets this on top of the read itself.
BROWSER_CONNECT_SECONDS = 65
OPTIONAL_DETAIL_SECONDS = 5
LISTING_EXTRACTION_TIMEOUT_SECONDS = 30
LISTING_EXTRACTION_BUDGET_SECONDS = LISTING_EXTRACTION_TIMEOUT_SECONDS + 5


class _LocationReadState(TypedDict, total=False):
    url: str


@dataclass(frozen=True)
class _LocationReadContext:
    backend: object
    session: str


@lru_cache(maxsize=1)
def _location_read_graph():
    from httpx import ReadError
    from langgraph.graph import END, START, StateGraph
    from langgraph.types import RetryPolicy

    async def observe(_state, runtime: Runtime[_LocationReadContext]):
        context = runtime.context
        return {"url": await context.backend.run_js(context.session, "() => location.href")}

    return (StateGraph(_LocationReadState, context_schema=_LocationReadContext)
        .add_node("observe", observe, retry_policy=RetryPolicy(
            max_attempts=2, initial_interval=.1, jitter=False,
            retry_on=(ConnectionResetError, BrokenPipeError, ReadError)))
        .add_edge(START, "observe")
        .add_edge("observe", END)
        .compile())


async def _read_browser_location(backend, session: str) -> str:
    result = await _location_read_graph().ainvoke({}, context=_LocationReadContext(backend, session))
    return result["url"]


def browser_read_expression(script):
    # Browser reads supply both functions and already-evaluated expressions.
    source = script.strip().rstrip(';')
    expression = (
        f"(() => {{ const value = ({source}\n); "
        "return typeof value === 'function' ? value() : value; })()"
    )
    return expression


# The viewer that shows a PDF has no text of its own. The page that holds it can still read its own address,
# with the same sign-in, and mostly from what the browser just loaded.
_SHOWN_PDF = """async () => {
    if (document.contentType !== 'application/pdf') return null;
    const response = await fetch(location.href, {cache: 'force-cache', credentials: 'same-origin', redirect: 'error'});
    const type = (response.headers.get('content-type') || '').split(';')[0].trim().toLowerCase();
    if (!response.ok || type !== 'application/pdf') return null;
    const bytes = new Uint8Array(await response.arrayBuffer());
    if (bytes.length > LIMIT) return null;
    let text = '';
    for (let at = 0; at < bytes.length; at += 32768) text += String.fromCharCode(...bytes.subarray(at, at + 32768));
    return {url: location.href, data: btoa(text)};
}"""


async def pdf_document(url, data, limit):
    """The text of a PDF as a captured page, or None when it has none, such as a scan."""
    from nullion.tools import _extract_pdf_text

    spans = []
    try:
        text, pages, _ = await asyncio.to_thread(_extract_pdf_text, data, limit=limit + 1, page_spans=spans)
    except Exception as exc:
        logger.info("PDF extraction failed (%s)", type(exc).__name__)
        return None
    return {"url": url, "text": text, "links": [], "pdf_pages": pages, "pdf_page_spans": spans} if text else None


async def shown_pdf_document(backend, session, url, limit):
    """The text of the PDF that is open in this tab, whichever way the page was opened, or None."""
    from nullion.tools import _WEB_FETCH_MAX_BODY_BYTES

    try:
        shown = await backend.run_js(session, _SHOWN_PDF.replace("LIMIT", str(_WEB_FETCH_MAX_BODY_BYTES)))
        if not isinstance(shown, dict) or shown.get("url") != url:
            return None
        data = base64.b64decode(shown["data"], validate=True)
    except Exception as exc:
        logger.info("A shown PDF could not be read (%s)", type(exc).__name__)
        return None
    return await pdf_document(url, data, limit)


def results_missing(data):
    """Whether a results page shows only the engine's own menu, or hardly a word beside it.

    A sentence that says nothing was found is an answer.
    """
    text, links = str(data.get("text") or ""), data.get("links") or ()
    if not links or len(text) >= SEARCH_SHELL_CHARS:
        return False
    for label in sorted({str(link.get("text") or "") for link in links}, key=len, reverse=True):
        text = text.replace(label, " ") if label else text
    return len("".join(text.split())) < 12


async def settled_results(backend, session, seconds):
    """Wait while an engine hides its stand-in results and loads the real ones, which some do right after loading."""
    deadline = time.monotonic() + seconds
    await asyncio.sleep(max(0, min(SEARCH_SETTLE_SECONDS, seconds)))
    # A script can't run while the next document replaces this one.
    with suppress(Exception):
        while await backend.run_js(session, _RESULTS_HIDDEN) is True and time.monotonic() < deadline:
            await asyncio.sleep(.1)


async def filled_capture(backend, session, script, observe_load, seconds):
    """Read a page that shows only a shell again until its scripts have filled it, within one short wait.

    A shell that stays is returned as it is. A sentence on it, such as an error of the site, is what the page says.
    """
    capture = await backend.run_js(session, script)
    if not (isinstance(capture, dict) and capture.pop("unfilled", False)):
        return capture
    deadline = time.monotonic() + min(DOCUMENT_READY_SECONDS, seconds)
    while time.monotonic() < deadline:
        await asyncio.sleep(SHELL_LOOK_SECONDS)
        capture = await backend.run_js(session, script)
        if not (isinstance(capture, dict) and capture.pop("unfilled", False)):
            # Its first content can be only a part.
            await observe_load()
            capture = await backend.run_js(session, script)
            break
    if isinstance(capture, dict):
        capture.pop("unfilled", None)
        capture["looked_again"] = True
    return capture


def text_links_script(selector=None, *, capture_text=False, include_links=True, capture_sections=False,
                      ready_selector=None, ready_text=None, listing_candidates=False, capture_metadata=False,
                      capture_listing_details=False, notice_shell=False):
    text_check = f"({VISIBLE_TEXT_PREDICATE})(readyText)" if ready_text else "false"
    return """observedRoot => {
        CAPTURE_TIMES
        const {selector, captureText, includeLinks, captureSections, readySelector, readyText, listingCandidates, captureMetadata, captureListingDetails, noticeShell} = OPTIONS;
        const root = observedRoot == null ? (selector ? document.querySelector(selector) : document.body) : observedRoot;
        if (!root) return {document_title:document.title, links:[], headings:[], link_coverage:{scope_found:false}};
        const captured = {url:location.href};
        let shell = false;
        const references = document.createElement('div');
        const visible = node => node.getClientRects().length > 0
            && !setAside(node)
            && (node.checkVisibility ? node.checkVisibility({opacityProperty:true,visibilityProperty:true})
                                     : getComputedStyle(node).visibility === 'visible');
        if (readySelector || readyText) {
            const selectorReady = !readySelector || [...document.querySelectorAll(readySelector)].some(visible);
            const textReady = !readyText || MATCH_RENDERED_TEXT;
            captured.readiness_matched = selectorReady && textReady;
        }
        if (captureText) {
            captured.text_visible = visible(root) || (getComputedStyle(root).display === 'contents'
                && [...root.children].some(visible));
            if (!captured.text_visible)
                return {...captured, link_coverage:{scope_found:false}};
            captured.text = root.innerText;
            Object.assign(captured, capturedTimes(root, visible, {page:true}));
            // A page that its scripts still have to fill can show only a note to wait, or a link to its own main part.
            const parts = noticeShell && !selector && document.scripts.length && captured.text.length < SHELL_CHARS
                ? [...root.querySelectorAll('a,button,input:not([type="hidden"]),select,textarea,iframe,h1,h2,h3,h4,h5,h6,[role="heading"]')].filter(visible) : null;
            const place = url => url.split('#')[0];
            if (parts?.every(node => node.localName === 'a' && (node.protocol === 'javascript:'
                    || node.href.includes('#') && place(node.href) === place(location.href)))) {
                captured.unfilled = true;
                shell = !parts.reduce((words, node) => words.replace(node.innerText.trim(), ''), captured.text).trim();
                if (shell) captured.text = '';
            }
        }
        if (captureMetadata) {
            let chars = 0;
            captured.metadata_markup = [];
            const graph = ['og:type', 'og:site_name'].flatMap(key => {
                const tags = [...document.head.querySelectorAll('meta[property="' + key + '"]')];
                const markup = tags.slice(0, 3).map(tag => tag.outerHTML);
                if (key === 'og:site_name' && tags.length > markup.length) return [];
                return markup.every(html => html.length < 1024) ? markup : [];
            });
            if (graph.length) captured.open_graph_markup = graph.join('');
            const published = [...document.head.querySelectorAll('meta[property="article:published_time"]')]
                .slice(0, 3).map(tag => (tag.content || '').trim()).filter(value => value && value.length <= 40);
            // Every block gives its articles' publication dates, also one that is over the limit. Never its text.
            const dated = [];
            const short = value => typeof value === 'string' && value.length <= 500;
            const link = value => short(value) ? value : short(value?.['@id']) ? value['@id'] : short(value?.url) ? value.url : undefined;
            const collect = root => {
                const queue = [root];
                for (let seen = 0; queue.length && seen < 5000 && dated.length < 24; seen++) {
                    const node = queue.shift();
                    if (!node || typeof node !== 'object') continue;
                    if (short(node.datePublished) && (node.url || node.mainEntityOfPage))
                        dated.push({type: [node['@type']].flat().filter(short).slice(0, 4), url: link(node.url),
                                    page: link(node.mainEntityOfPage), datePublished: node.datePublished.slice(0, 40)});
                    queue.push(...Object.values(node).slice(0, 1000));
                }
            };
            for (const script of [...document.querySelectorAll('script[type="application/ld+json"]')].slice(0, 12)) {
                const block = script.outerHTML;
                if (block.length <= 2_000_000) try { collect(JSON.parse(script.textContent)); } catch {}
                if (chars + block.length > 24_000) continue;
                chars += block.length;
                captured.metadata_markup.push(block);
            }
            if (dated.length || published.length) captured.publication_claims = {entities:dated, tags:published};
        }
        if (captureSections) {
            let rows = 0;
            let chars = 0;
            // Public read-only pages can expose static specs in collapsed
            // ARIA panels. Never click a control or import arbitrary hidden text.
            const panels = new Set();
            if (captureMetadata && !selector) {
                for (const button of root.querySelectorAll('button[aria-expanded="false"][aria-controls]:enabled')) {
                    if (!visible(button)) continue;
                    const panel = document.getElementById(button.getAttribute('aria-controls'));
                    if (panel && root.contains(panel) && panel.parentElement && visible(panel.parentElement)
                        && getComputedStyle(panel).display === 'none') panels.add(panel);
                }
            }
            const disclosed = cell => {
                if (cell.childElementCount || setAside(cell)) return false;
                for (let node = cell; node; node = node.parentElement) {
                    const style = getComputedStyle(node);
                    if (style.visibility !== 'visible' || style.opacity === '0' || style.contentVisibility === 'hidden') return false;
                    if (style.display === 'none') return panels.has(node);
                }
                return false;
            };
            // A page can mark a row's label with a role instead of a TH.
            const label = cell => cell.localName === 'th' || cell.getAttribute('role') === 'rowheader';
            for (const table of root.querySelectorAll('table')) {
                const snapshot = references.appendChild(document.createElement('table'));
                for (const row of table.rows) {
                    const rendered = visible(row);
                    if (!rendered && !(panels.size && row.cells.length === 2 && label(row.cells[0])
                        && !label(row.cells[1]) && [...row.cells].every(disclosed))) continue;
                    const cells = rendered ? [...row.cells].filter(visible).slice(0, 16) : [...row.cells];
                    if (!cells.length) continue;
                    if (!rendered) captured.disclosed_table_rows = true;
                    const record = snapshot.insertRow();
                    for (const cell of cells) {
                        const target = record.appendChild(document.createElement(label(cell) ? 'th' : 'td'));
                        if (cell.scope) target.scope = cell.scope;
                        else if (cell.localName !== 'th' && label(cell)) target.scope = 'row';
                        if (cell.colSpan > 1) target.colSpan = cell.colSpan;
                        if (cell.rowSpan !== 1) target.rowSpan = cell.rowSpan;
                        target.textContent = cell.innerText.trim().slice(0, 500);
                    }
                    chars += record.outerHTML.length;
                    if (++rows >= 100 || chars >= 32_000) break;
                }
                if (rows >= 100 || chars >= 32_000) break;
            }
            if (rows) captured.has_tables = true;
        }
        const headingSelector = 'h1,h2,h3,h4,h5,h6,[role="heading"]';
        const headings = usableFirst([...(root.matches(headingSelector) ? [root] : []), ...root.querySelectorAll(headingSelector)]
            .filter(visible));
        captured.document_title = document.title;
        headings.slice(0,24).forEach(node => {
            const heading = references.appendChild(document.createElement('span'));
            const level = node.matches('[role="heading"]') ? Number(node.getAttribute('aria-level')) : Number(node.tagName.slice(1));
            heading.setAttribute('data-level', String(Number.isSafeInteger(level) && level > 0 ? level : 2));
            heading.setAttribute('data-rendered', node.innerText.trim().slice(0,1000));
        });
        captured.heading_coverage = {scope_found:true,observed_count:headings.length,returned_count:Math.min(24,headings.length),truncated:headings.length>24};
        if (!includeLinks) return {...captured, reference_markup:references.innerHTML};
        const anchors = usableFirst([...(root.matches('a[href]') ? [root] : []), ...root.querySelectorAll('a[href]')]
            .filter(node => !shell && visible(node) && ['http:', 'https:'].includes(node.protocol)));
        // Menus and adverts come first on a page. If not all links fit, those that head an entry stay, then those of the
        // main part. The kept ones keep their order.
        let entriesTruncated = false;
        const mostTelling = (nodes, limit) => {
            if (nodes.length <= limit) return nodes;
            const rank = node => node.closest('nav,aside,footer,[role="navigation"],[role="dialog"]') ? 2
                : node.closest(headingSelector) || node.querySelector(headingSelector) ? 0
                : node.closest('main,[role="main"],article,[role="article"]') ? 1 : 2;
            const ranks = new Map(nodes.map(node => [node, rank(node)]));
            const kept = new Set([...nodes].sort((one, two) => ranks.get(one) - ranks.get(two)).slice(0, limit));
            entriesTruncated = nodes.some(node => !kept.has(node) && ranks.get(node) === 0);
            return nodes.filter(node => kept.has(node));
        };
        const eligible = new Set(listingCandidates ? anchors.filter(node =>
            (selector || node.closest('main,[role="main"],article,[role="article"]'))
            && !node.hasAttribute('download')
            && !node.closest('nav,aside,footer,[role="navigation"],[role="dialog"]')
            && (!node.checkVisibility || node.checkVisibility({opacityProperty:true,visibilityProperty:true})))
            : []);
        const orderedAnchors = mostTelling(listingCandidates
            ? [...eligible, ...anchors.filter(node => !eligible.has(node))]
            : anchors, 200);
        if (captureSections) {
            let chars = 0;
            const scopes = new Set();
            const linkIndices = new Map(orderedAnchors.map((node, index) => [node, index]));
            // Give Crawl4AI the individual linked rows instead of one
            // concatenated list. Plain lists remain part of the section.
            // A row of sibling links can be the entire schedule. Keep its
            // rendered labels separate without copying arbitrary div text.
            const linkRow = 'div:has(>a[href] ~ a[href]):not(:has(>:not(a[href])))';
            const selectorForText = 'h2,h3,p,ul,ol,dl,dd,time,[itemprop][content],li:has(a[href]),li a[href],' + linkRow;
            const linkedLists = new Set([...root.querySelectorAll(
                ':is(ul,ol) > li:has(a[href]) ~ li:has(a[href])')].map(row => row.parentElement));
            captured.listing_markup = [];
            for (const heading of [...headings, ...linkedLists]) {
                const list = linkedLists.has(heading);
                if (!(list || heading.matches('h2,h3')) || !(selector || heading.closest('main,[role="main"],article,[role="article"]'))
                    || heading.closest('nav,aside,footer,[role="navigation"],[role="dialog"]')) continue;
                if (list && [...scopes].some(existing => existing.contains(heading))) continue;
                let scope = list ? heading : heading.closest('article,[role="article"],li,[role="listitem"]') || heading.parentElement;
                if (!root.contains(scope)) scope = root;
                if (scopes.has(scope)) continue;
                scopes.add(scope);
                // Preserve the DOM relationships used by Crawl4AI XPath, without
                // copying scripts, media payloads, event handlers or private attributes.
                const snapshot = document.implementation.createHTMLDocument('');
                const nodes = new Map();
                const copy = node => {
                    if (nodes.has(node)) return nodes.get(node);
                    const target = snapshot.createElement(node.localName);
                    nodes.set(node, target);
                    if (node.matches('[role="article"],[role="listitem"],[role="heading"]')) target.setAttribute('role', node.getAttribute('role'));
                    if (node.matches('a[href]')) {
                        target.setAttribute('href', node.getAttribute('href'));
                        if (linkIndices.has(node)) target.setAttribute('data-link-index', linkIndices.get(node));
                    }
                    if (node !== scope) copy(node.parentElement).appendChild(target);
                    return target;
                };
                const clone = copy(scope);
                if (scope.matches('article,li,[role="article"],[role="listitem"]')) {
                    clone.setAttribute('data-listing-card', 'true');
                }
                for (const node of [scope, ...scope.querySelectorAll(
                        selectorForText + ',' + headingSelector + ',article,section,[role="article"],[role="listitem"],h2 a[href],h3 a[href]')]) {
                    const target = copy(node);
                    if (linkedLists.has(node)) {
                        target.setAttribute('data-listing-rows', 'true');
                        continue;
                    }
                    if (node.matches(selectorForText) && visible(node)
                            && !node.closest('nav,aside,footer,[role="navigation"],[role="dialog"]')) {
                        // Only the group supplies values, even for nested time elements.
                        if (node.parentElement?.closest(linkRow)) continue;
                        const grouped = node.matches(linkRow);
                        // Direct text can label different days between links.
                        if (grouped && [...node.childNodes].some(child =>
                            child.nodeType === Node.TEXT_NODE && child.textContent.trim())) continue;
                        if (grouped) target.setAttribute('data-nullion-link-row','true');
                        const rendered = grouped
                            ? [...node.children].filter(visible).map(a => a.innerText.trim()).join('\\n')
                            : node.innerText.trim();
                        if (rendered) {
                            target.setAttribute('data-nullion-rendered', rendered);
                            const times = capturedTimes(node, visible).timestamps;
                            if (times) target.setAttribute('data-nullion-times', JSON.stringify(times));
                        }
                    }
                }
                let markup = clone.outerHTML;
                if (chars + markup.length > 24000) {
                    captured.listing_markup_truncated = true;
                    // Bound transport at a whole heading boundary. Keep the
                    // original ancestry and links for the XPath strategy.
                    const starts = [...clone.querySelectorAll('h2,h3,[data-listing-rows] > li')];
                    const range = snapshot.createRange();
                    let low = 0, high = starts.length;
                    markup = '';
                    while (low + 1 < high) {
                        const middle = (low + high) >> 1;
                        const boundary = starts[middle].closest('a[href]') || starts[middle];
                        range.selectNodeContents(clone);
                        range.setEndBefore(boundary === clone ? starts[middle] : boundary);
                        const prefix = clone.cloneNode(false);
                        prefix.append(range.cloneContents());
                        const fragment = prefix.outerHTML;
                        if (chars + fragment.length <= 24000) {
                            low = middle;
                            markup = fragment;
                        } else high = middle;
                    }
                    if (!markup) continue;
                }
                captured.listing_markup.push(markup);
                chars += markup.length;
            }
            captured.listing_base_url = document.baseURI;
        }
        const normalize = value => ' ' + value.normalize('NFKC').toLowerCase()
            .replace(/[^\\p{L}\\p{M}\\p{N}]+/gu, ' ').trim() + ' ';
        const title = normalize(document.title);
        const matchingHeadings = headings.filter(node => node.matches('h1')).map(node => node.innerText.trim())
            .filter(label => label.length <= 500 && normalize(label).trim() && title.includes(normalize(label)));
        const primary = matchingHeadings.length === 1 ? matchingHeadings[0] : null;
        // Preserve the previous cost threshold for optional detail extraction only.
        // A short heading is still evidence in this atomic capture.
        const autoDetail = primary !== null && normalize(primary).trim().length >= 24;
        let listingDetailChars = 0;
        function listingDetail(node) {
            if (!captureListingDetails || !eligible.has(node) || listingDetailChars >= 24000) return {};
            const card = node.closest('article,li,[role="article"],[role="listitem"]');
            // Only one heading can own a card. A secondary link to that
            // destination cannot make a sibling heading part of the record.
            const members = card && root.contains(card) ? [...card.querySelectorAll('a[href]')] : [];
            const headings = members.filter(link => link.closest(headingSelector) || link.querySelector(headingSelector));
            const ownsCard = members.length && card.querySelectorAll(headingSelector).length <= 1
                && (members.length === 1 || (headings.length === 1 && headings[0] === node
                    && members.every(link => link.href === node.href)));
            const scope = ownsCard ? card : node;
            const text = (scope.innerText || '').trim();
            if (!text || text.length > 800 || listingDetailChars + text.length > 24000) return {};
            listingDetailChars += text.length;
            return {listing_candidate_text: text};
        }
        // Keep the browser's selected tab -> panel relationship on its links.
        const selections = new Map();
        if (captureSections) {
            for (const tab of root.querySelectorAll('[role="tab"][aria-selected="true"][aria-controls]')) {
                const panel = document.getElementById(tab.getAttribute('aria-controls'));
                if (!panel || !root.contains(panel) || !panel.matches('[role="tabpanel"]')
                    || !visible(tab) || !visible(panel)) continue;
                selections.set(panel, selections.has(panel) ? null : tab.innerText.trim());
            }
        }
        const rowIds = new Map(), cardIds = new Map();
        for (const node of orderedAnchors) {
            const link = references.appendChild(document.createElement('a'));
            link.setAttribute('href', node.href);
            link.setAttribute('data-rendered', (node.innerText || node.getAttribute('aria-label') || '').trim().slice(0,500));
            const selected = selections.size && selections.get(node.closest('[role="tabpanel"]'));
            if (selected && selected.length <= 128) link.setAttribute('data-selected-tab', selected);
            // Navigation only. A secondary anchor does not own the heading's facts.
            const card = captureSections && node.closest('article,li,[role="article"],[role="listitem"]');
            if (card && root.contains(card)) {
                if (!cardIds.has(card)) {
                    const titles = card.querySelectorAll(headingSelector);
                    cardIds.set(card, titles.length === 1 && titles[0].closest('article,li,[role="article"],[role="listitem"]') === card
                        ? String(cardIds.size) : null);
                }
                if (cardIds.get(card) !== null) link.setAttribute('data-navigation-card', cardIds.get(card));
            }
            const row = captureSections && node.closest('tr');
            const cell = row && node.closest('td,th');
            if (cell && cell.parentElement === row && !row.closest('nav,aside,footer,[role="navigation"]')) {
                if (!rowIds.has(row)) rowIds.set(row, rowIds.size);
                link.setAttribute('data-table-row', String(rowIds.get(row)));
                link.setAttribute('data-table-cell', String(cell.cellIndex));
            }
            for (const [key, value] of Object.entries(listingDetail(node))) link.setAttribute('data-' + key, value);
            if (eligible.has(node)) link.setAttribute('data-listing_candidate', '1');
            if (captureSections && (selector || node.closest('main,[role="main"],article,[role="article"]'))
                    && !node.closest('nav,aside,footer,[role="navigation"],[role="dialog"]'))
                link.setAttribute('data-listing_content_link', '1');
            if (node.closest('h1,h2,h3,[role="heading"]') || node.querySelector('h1,h2,h3,[role="heading"]'))
                link.setAttribute('data-heading_link', '1');
        }
        return {...captured, reference_markup:references.innerHTML,
            primary_heading:primary, auto_detail:autoDetail,
            link_coverage:{scope_found:true, observed_count:anchors.length, returned_count:orderedAnchors.length, truncated:anchors.length>orderedAnchors.length, entries_truncated:entriesTruncated}};
    }""".replace('CAPTURE_TIMES', CAPTURE_TIMES).replace('MATCH_RENDERED_TEXT', text_check).replace('SHELL_CHARS', str(SHELL_CHARS)).replace('OPTIONS', json.dumps(dict(selector=selector, captureText=capture_text, includeLinks=include_links, captureSections=capture_sections,
                                           readySelector=ready_selector, readyText=ready_text, listingCandidates=listing_candidates,
                                           captureMetadata=capture_metadata, captureListingDetails=capture_listing_details,
                                           noticeShell=notice_shell)))


class CapturedListingRow(BaseModel):
    title: str
    detail: str
    url: str | None = None
    listing_link_indices: list[int] | None = None
    page_section: bool | None = None


def _parse_captured_listings(capture, page_url, *, snapshot=None, augment=False):
    from urllib.parse import urljoin

    from nullion.redaction import redact_text

    fragments, base = snapshot if snapshot is not None else (
        capture.pop("listing_markup", ()), capture.pop("listing_base_url", page_url),
    )
    clipped = capture.pop("listing_markup_truncated", False)
    if capture.get("url") != page_url or not fragments:
        return
    from .crawl4ai_records import listing_sections

    links = capture.get("links", ())
    records = list(capture.get("section_records", ())) if augment else []
    covered = {index: record for record in records for index in record.get("listing_link_indices", ())}
    for markup in fragments:
        for title, href, detail, card, index, times in listing_sections(markup, page_url, include_times=True):
            if not title or len(title) > 240:
                continue
            try:
                url = urljoin(base, href) if href else None
            except ValueError:
                url = None
            link = links[index] if index is not None and 0 <= index < len(links) else None
            if link and link.get("url") != url:
                link = None
            if augment and url:
                if not link or not link.get("listing_candidate") or url == page_url:
                    continue
                if index in covered:
                    if times:
                        covered[index]["timestamps"] = times
                    continue
            if url and link and (not augment or not link.get("listing_model_item")):
                link["listing_heading_link"] = True
            if detail:
                clean_detail = redact_text(detail)
                record = CapturedListingRow(title=redact_text(title)[:240], detail=clean_detail,
                                            url=url if url and redact_text(url) == url else None,
                                            page_section=True if not (card or href) else None,
                                            listing_link_indices=[index] if link else None).model_dump(exclude_none=True)
                if times:
                    record["timestamps"] = times
                if record not in records:
                    records.append(record)
    if records and (augment or len(records) >= 2 or any(row.get("timestamps") for row in records)):
        capture["section_records"] = records
        capture["section_coverage"] = {"observed_count": len(records), "returned_count": len(records),
                                       "truncated": clipped}


async def _structured_page_evidence(capture, page_url):
    from nullion.html_source_reads import publisher_open_graph
    from .page_metadata import article_publication_date, captured_page_evidence, followed_page_event
    from nullion.search_coverage import search_page_query

    markup = capture.pop("metadata_markup", None)
    open_graph = capture.pop("open_graph_markup", None)
    claims = capture.pop("publication_claims", None)
    if capture.get("url") != page_url:
        return {}
    article, site_name = await asyncio.to_thread(publisher_open_graph, open_graph) if open_graph else (False, None)
    fields, events, subject_id, role, product_name = (await asyncio.to_thread(captured_page_evidence, markup, page_url,
        capture.get("links", ())) if markup else ((), (), None, None, None))
    # Social previews can call a product an article. Prefer the structured
    # owner only when PyLD bound that product to the opened URL.
    if product_name and subject_id == page_url and not role:
        article = False
    if product_name and not article and not capture.get("auto_detail", capture.get("primary_heading")):
        from nullion.source_context_projection import _sole_captured_h1

        heading = _sole_captured_h1({**capture, "atomic_text_capture": True})
        if heading and len(heading) <= 180 and heading == product_name:
            capture["primary_heading"] = heading
            if "auto_detail" in capture:
                capture["auto_detail"] = True
    discovery = not subject_id and search_page_query(page_url, capture.get("document_title"))
    # Kept apart from the page's facts: a date alone is no content, and it answers only
    # for the article itself, never for an item the article mentions.
    published = (article_publication_date(page_url, claims) if claims and not discovery and (
        role == "publisher_article" or article and not role) else None)
    followed = (await asyncio.to_thread(followed_page_event, markup, page_url)
                if markup and not discovery and not events and not subject_id else None)
    return {**({role: True} if role else {}),
            **({"article_published_at": published} if published else {}),
            **({"followed_event": followed} if followed else {}),
            **({"publisher_collection": True} if discovery else {}),
            **({"publisher_article": True} if article else {}),
            **({"publisher_site_name": site_name} if site_name else {}),
            **({"structured_metadata": fields} if fields else {}),
            **({"structured_event_records": events, "atomic_event_capture": True} if events else {}),
            **({"captured_subject_id": subject_id} if subject_id else {})}


def _captured_table(table_html: str) -> dict:
    from lxml.etree import ParserError

    from .crawl4ai_records import rendered_table_rows

    rows = []
    headers = []
    offset = 0
    try:
        tables = list(rendered_table_rows(table_html))
    except (ParserError, ValueError):
        return {}
    for columns, attributes, records in tables:
        header = {"offset": offset, "columns": [" ".join(key.split()) for key in columns]}
        if attributes:
            header["row_headers"] = True
        headers.append(header)
        for record in records:
            cells = [" ".join(str(cell).split()) for cell in record]
            row = "\t".join(cells)
            if sum(bool(cell) for cell in cells) < 2 or len(row) > 2000:
                continue
            if offset + len(row) + 1 > 32_000:
                return {"table_text": "\n".join(rows), "table_headers": headers}
            rows.append(row)
            offset += len(row) + 1
    return {"table_text": "\n".join(rows), "table_headers": headers} if rows else {}


def listing_snapshot_script(selector: str | None) -> str:
    """Extract the page's visible linked content headings in publisher order."""
    return Template(r"""() => {
        const {selector} = $options;
        const root = selector ? document.querySelector(selector) :
            document.querySelector('main,[role="main"]') || document.body;
        if (!root) return null;
        $set_aside
        const visible = node => !setAside(node)
            && (node.checkVisibility
                ? node.checkVisibility({opacityProperty: true, visibilityProperty: true})
                : node.getClientRects().length && getComputedStyle(node).visibility === 'visible');
        const headings = root.querySelectorAll('h1,h2,h3,h4,h5,h6,[role="heading"]');
        const page = new URL(location.href);
        page.hash = '';
        const groups = new Map();
        const captured = document.createElement('div');
        for (const heading of headings) {
            const article = heading.closest('article,[role="article"]');
            if (!visible(heading) || heading.closest('nav,aside,footer,[role="navigation"],[role="dialog"]')
                    || (!article && (root === document.body || heading.closest('header')))) continue;
            const title = heading.innerText.replace(/\s+/g, ' ').trim();
            if (!title || title.length > 240) continue;
            const anchors = heading.closest('a[href]')
                ? [heading.closest('a[href]')] : [...heading.querySelectorAll('a[href]')];
            const links = new Set();
            for (const anchor of anchors) {
                if (!visible(anchor) || anchor.hasAttribute('download')
                        || !['http:', 'https:'].includes(anchor.protocol)) continue;
                const link = new URL(anchor.href);
                if (link.username || link.password || link.href.length > 1500
                        || link.host !== page.host) continue;
                const destination = new URL(link);
                destination.hash = '';
                if (destination.href !== page.href) links.add(link.href);
            }
            if (links.size !== 1) continue;
            const [url] = links;
            const group = heading.closest('li,[role="listitem"]')?.parentElement ||
                heading.closest('a[href]')?.parentElement || heading.parentElement;
            const groupInScope = group && root.contains(group);
            const articleInScope = article && root.contains(article);
            const lead = !articleInScope && root !== document.body && heading.matches('h1,[role="heading"][aria-level="1"]')
                && anchors.length === 1 && [...anchors[0].querySelectorAll('time[datetime]')]
                    .some(time => /^\d{4}-\d{2}-\d{2}(?:[Tt ]|$$)/.test(time.dateTime)
                        && Number.isFinite(Date.parse(time.dateTime)) && visible(time));
            if (!groupInScope && !articleInScope && !lead) continue;
            if (groupInScope && !groups.has(group)) groups.set(group, groups.size);
            const row = captured.appendChild(document.createElement('a'));
            row.setAttribute('href', url);
            row.setAttribute('data-rendered', title);
            if (groupInScope) row.setAttribute('data-group', groups.get(group));
            if (articleInScope) row.setAttribute('data-article', '1');
            if (lead) row.setAttribute('data-lead', '1');
        }
        return {url: location.href, listing_references:captured.innerHTML};
    }""").substitute(options=json.dumps({"selector": selector}), set_aside=SET_ASIDE)


def observed_link_script(text: str) -> str:
    return Template(r"""() => {
        const normalize = value => String(value || '').replace(/\s+/g, ' ').trim();
        const expected = normalize($label);
        const rendered = node => {
            if (node.checkVisibility) {
                return node.checkVisibility({opacityProperty: true, visibilityProperty: true});
            }
            if (!node.getClientRects().length || getComputedStyle(node).visibility !== 'visible') return false;
            for (let ancestor = node; ancestor; ancestor = ancestor.parentElement) {
                const style = getComputedStyle(ancestor);
                if (Number(style.opacity) === 0 || style.contentVisibility === 'hidden') return false;
            }
            return true;
        };
        const links = [...new Set([...document.querySelectorAll('a[href]')]
            .filter(node => ['http:', 'https:'].includes(node.protocol)
                && !node.hasAttribute('download')
                && !node.closest('[inert], [aria-disabled="true" i]')
                && rendered(node)
                && normalize(node.innerText || node.getAttribute('aria-label')) === expected)
            .map(node => node.href))].slice(0, 2);
        return {url: location.href, links};
    }""").substitute(label=json.dumps(text))


class PageContextMatch(BaseModel):
    model_config = ConfigDict(extra="forbid")
    selector: str = Field(min_length=1, max_length=500,
        description="Observed unique selector for rendered context text, a selected option label, or a date/time control.")
    text: str = Field(min_length=1, max_length=140,
        description="Exact visible value expected for this request, such as its date, origin, or destination.")


class VerifyPageRecords(BaseModel):
    model_config = ConfigDict(extra="forbid")
    context: list[PageContextMatch] = Field(min_length=1, max_length=6,
        description="The visible values that together verify the requested context on this page.")
    row_selector: str = Field(min_length=1, max_length=500,
        description="Observed selector for the visible result rows, relative to the selected results region.")
    fields: dict[Literal["title", "price_text", "compact_text"], str] = Field(min_length=1, max_length=3,
        description="Required native fields and their observed selectors, relative to each result row. "
                    "Include title and price_text for priced options.")


class LinkSourceRecords(VerifyPageRecords):
    selector: str = Field(min_length=1, max_length=1000,
        description="Observed region on the source page containing the useful overview rows.")


def verified_items_script(extraction, *, selector, verification, check_context=True):
    """Read request context and its records in the same DOM evaluation."""
    from .browser_observation import CONTROL_DOM
    from .browser_tools import _rendered_native_select_label_script

    from nullion.browser_verified_records import MAX_PAGE_RECORDS

    plan = verification.model_dump()
    plan["row_limit"] = MAX_PAGE_RECORDS
    plan = json.dumps({**plan, "scope_selector": selector, "baseline": not check_context})
    return Template(r"""() => {
        const plan = $plan;
        const visible = node => node.checkVisibility
            ? node.checkVisibility({opacityProperty: true, visibilityProperty: true})
            : node.getClientRects().length && getComputedStyle(node).visibility === 'visible';
        const normalize = value => String(value || '').replace(/\s+/g, ' ').trim();
        const textOf = normalize;
        $control_dom
        $rendered_select_label
        const visibleBox = node => node.getClientRects().length > 0
            && getComputedStyle(node).visibility === 'visible'
            && (!node.checkVisibility || node.checkVisibility({visibilityProperty: true}));
        const dateTypes = new Set(['date', 'datetime-local', 'month', 'time', 'week']);
        // A document-level filter can govern nested content. A component's
        // internal field cannot establish context for its sibling's rows.
        const owners = new Set();
        function* componentRoots(element) {
            for (let node = element; node; node = composedParent(node)) {
                if (node.parentNode instanceof ShadowRoot) yield node.parentNode;
            }
        }
        const valueAt = (root, selector, limit, context = false) => {
            const matches = controlNodes(root, selector).filter(node => visible(node)
                || (context && renderedNativeSelectLabel(node, visibleBox)));
            if (matches.length !== 1) return '';
            const element = matches[0];
            if (context) {
                const [owner] = componentRoots(element);
                if (owner) owners.add(owner);
            }
            let displayed = '';
            if (composedClosest(element, privateOrHidden) || element.isContentEditable
                    || element.tagName === 'TEXTAREA') return '';
            if (element.tagName === 'INPUT') {
                if (!context || !dateTypes.has(element.type)) return '';
                displayed = element.value;
            } else if (element.tagName === 'SELECT') {
                if (!context || element.multiple || element.size > 1) return '';
                displayed = visible(element) ? nativeSelectLabel(element) : renderedNativeSelectLabel(element, visibleBox);
            } else {
                displayed = controlText(element);
            }
            const value = normalize(displayed);
            return value.length <= limit ? value : '';
        };
        const context = [];
        for (const check of plan.context) {
            const value = valueAt(document, check.selector, 140, true);
            if (plan.baseline) continue;
            if (!value || value !== normalize(check.text)) return {verified_context: null};
            context.push(value);
        }
        const rows = new Set();
        const rowLimit = plan.row_limit + (plan.baseline ? 1 : 0);
        for (const scope of controlNodes(document, plan.scope_selector)) {
            if (!visible(scope)) continue;
            for (const row of controlNodes(scope, plan.row_selector)) {
                if (!visible(row)) continue;
                const ancestors = owners.size && new Set(componentRoots(row));
                if (!ancestors || [...owners].every(owner => ancestors.has(owner))) rows.add(row);
                if (rows.size >= rowLimit) break;
            }
            if (rows.size >= rowLimit) break;
        }
        const limits = {title: 180, price_text: 48, compact_text: 250};
        const records = [...rows].slice(0, plan.row_limit).map(row => Object.fromEntries(
            Object.entries(plan.fields).map(([name, selector]) => [name, valueAt(row, selector, limits[name])])
        ));
        return {...$extraction, url:location.href, verified_context: context, verified_records: records,
                ...(plan.baseline ? {verified_records_truncated: rows.size > plan.row_limit} : {})};
    }""").substitute(plan=plan, extraction="(" + extraction + ")",
        control_dom=CONTROL_DOM,
        rendered_select_label=_rendered_native_select_label_script())



class VirtualItemsRead(BaseModel):
    model_config = ConfigDict(extra="forbid")
    container_selector: str = Field(min_length=1, max_length=500, description="Observed CSS selector for the scrolling list container.")
    scroll_count: int = Field(default=4, ge=1, le=10)
    wait_after_scroll: float = Field(default=0.2, ge=0.05, le=0.8)


MAX_PAGE_TEXT_CHARS = 50_000
# A page or PDF that is read whole keeps this much, so that its last part can still be found. What the writer sees of it
# is decided later.
MAX_WHOLE_TEXT_CHARS = 2_000_000
# A check that a search engine shows instead of a result has a few sentences and no link.
ENGINE_CHECK_CHARS = 1_000


class PageRead(BaseModel):
    model_config = ConfigDict(extra="forbid")
    url: str | None = Field(default=None, min_length=1,
        description="Use an explicit URL unless reading a live page already open in this session. "
                    "Public reads and closed worker tabs do not open a page here.")
    follow_link_text: str | None = Field(default=None, min_length=1, max_length=500,
        description="For read-only navigation from url, follow the unique visible HTTP link with this exact label. "
                    "Use only a link observed on the source page. Readiness and extraction apply to its destination.")
    retain_link_source: LinkSourceRecords | None = Field(default=None,
        description="Omit for direct reads. With follow_link_text only, provide a selector object, never a boolean. "
                    "Verified overview rows remain available if the destination fails.")
    read_kind: Literal["items", "detail", "text", "listing"] = Field(default="items",
        description="Use listing for explicit URLs when an ordered snapshot of linked titles and URLs "
                    "is needed. A single listing can be delivered directly. Use text "
                    "for summaries, direct destination identity and visible content. Use items for structured lists. "
                    "Use detail only for a known, visibly scoped record.")
    listing_outcome_ids: list[str] = Field(default_factory=list, max_length=14,
        description="For a listing read, copy the declared outcome IDs that require exactly the listing titles, "
                    "listed URLs or source page. This lets the runtime bind the capture and finish. Include all "
                    "pending required listing outcomes and omit this field when none were declared. "
                    "If there is a separate listed_link outcome for each item, give their IDs in display order.")
    selector: str | None = Field(default=None, min_length=1, max_length=1000)
    section_heading: str | None = Field(default=None, min_length=1, max_length=500)
    ready_selector: str | None = Field(default=None, min_length=1, max_length=500)
    ready_text: str | None = Field(default=None, min_length=1, max_length=200)
    expected_heading: str | None = Field(default=None, min_length=1, max_length=500,
        description="For detail reads, the visible product or record heading, or a distinctive phrase from it, observed "
                    "on the source page. Wait for one matching heading and scope the detail read to its record.")
    max_items: int = Field(default=30, ge=1, le=100)
    item_schema: RenderedItemSchema | None = Field(default=None,
        description="For items reads, reuse observed row and field selectors on a known listing layout.")
    detail_schema: RenderedDetailSchema | None = Field(default=None,
        description="For detail reads, extract one visible record using selectors observed on the page.")
    virtual_scroll: VirtualItemsRead | None = Field(default=None,
        description="Read a virtualized list on one explicit URL with an observed item_schema and scroll container.")
    layout_goal: str | None = Field(default=None, min_length=1, max_length=600,
        description="Optional goal for learning visible selectors on an unfamiliar public items or detail page. "
                    "A batch reads every page and may use one layout model call.")
    layout_min_items: int = Field(default=2, ge=2, le=100,
        description="For layout discovery, keep the ordinary result when a proposed listing has fewer rows.")
    research_query: str | None = Field(default=None, min_length=1, max_length=300,
        description="Only with read_kind=text. Omit for items, listing and detail. Prioritizes captured passages and links beyond the output limit.")
    max_text_chars: int = Field(default=16000, ge=1000, le=MAX_PAGE_TEXT_CHARS)
    verify_records: VerifyPageRecords | None = Field(default=None,
        description="Verify context and retain structured results for delivery if another source or the model times out.")

    @model_validator(mode="before")
    @classmethod
    def ignore_unused_ranking(cls, data):
        # Keep URL-only reads URL-only so linked article capture still applies.
        if isinstance(data, dict) and "research_query" in data and data.get("read_kind") != "text":
            return {k: v for k, v in data.items() if k != "research_query"}
        return data

    @field_validator("retain_link_source", mode="before", json_schema_input_type=LinkSourceRecords | StrictBool | None)
    @classmethod
    def source_records(cls, value, info: ValidationInfo):
        # Direct reads already retain the source. Following a link still
        # needs actual selectors to verify an additional set of records.
        if value is False or (value is True and not info.data.get("follow_link_text")):
            return None
        return value

    @model_validator(mode="after")
    def check_schema(self):
        if self.item_schema and (self.read_kind != "items" or self.section_heading or self.verify_records):
            raise ValueError("Use item_schema with an items read. Scope it with selector instead of section_heading or verify_records.")
        if self.detail_schema and (self.read_kind != "detail" or self.verify_records):
            raise ValueError("Use detail_schema with a detail read.")
        if self.layout_goal and (not self.url or self.read_kind not in {"items", "detail"}
                or self.verify_records or self.item_schema or self.detail_schema or self.section_heading or self.follow_link_text):
            raise ValueError("Layout discovery requires an explicit public items or detail URL and no existing schema.")
        if self.virtual_scroll and (not self.url or not self.item_schema or self.follow_link_text
                or not {"title", "url"}.issubset(self.item_schema.fields)):
            raise ValueError("Virtual scrolling requires an explicit URL and an observed schema with title and link selectors.")
        return self


MAX_PAGE_READ_BATCH = 10
# An engine that says nothing for this long no longer holds up its other searches.
FIRST_SEARCH_SECONDS = 6.
SEARCH_SETTLE_SECONDS = 0.3
# A page with less text than this and nothing to press can still be waiting for its content.
SHELL_CHARS = 300
SHELL_LOOK_SECONDS = 0.3
SEARCH_RELOAD_SECONDS = 4
# The menu of a results page alone is shorter than this.
SEARCH_SHELL_CHARS = 200
_RESULTS_HIDDEN = """() => { const regions = [...document.querySelectorAll('main,[role="main"]')];
    return regions.length > 0 && regions.every(node => getComputedStyle(node).display !== 'contents'
        && !node.getClientRects().length)
        || !regions.length && (document.body?.innerText || '').trim().length < SHELL_CHARS; }""".replace("SHELL_CHARS", str(SEARCH_SHELL_CHARS))
PAGE_READ_TOOLS = {"items": "browser_extract_items", "detail": "browser_extract_detail", "text": "browser_extract_text"}


class PageReadRecoveryConstraints(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    follow_link_text: str | None = Field(default=None, min_length=1, max_length=500)
    retain_link_source: LinkSourceRecords | None = None
    selector: str | None = Field(default=None, max_length=1000)
    section_heading: str | None = Field(default=None, max_length=1000)
    ready_selector: str | None = Field(default=None, max_length=1000)
    ready_text: str | None = Field(default=None, max_length=1000)
    expected_heading: str | None = Field(default=None, max_length=1000)
    max_items: int | None = None
    item_schema: RenderedItemSchema | None = None
    detail_schema: RenderedDetailSchema | None = None
    layout_goal: str | None = None
    layout_min_items: int | None = None
    virtual_scroll: VirtualItemsRead | None = None
    research_query: str | None = None
    max_text_chars: int | None = None


class TextSnapshotOptions(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    selector: str | None = Field(default=None, min_length=1, max_length=1000)
    max_text_chars: int = Field(default=16000, ge=1000, le=MAX_PAGE_TEXT_CHARS)


_RecoveryText = Annotated[str, StringConstraints(max_length=240)]


class PageReadFailure(BaseModel):
    """Fields the research planner can use to recover an ordinary page failure."""

    model_config = ConfigDict(extra="ignore", strict=True)

    status: Literal["failed"]
    requested_url: str = Field(max_length=1600)
    page_url: str | None = Field(default=None, max_length=1600)
    read_kind: _RecoveryText | None = None
    failure_reason: _RecoveryText | None = None
    failure_scope: _RecoveryText | None = None
    error: _RecoveryText | None = None
    status_code: int | _RecoveryText | None = None
    read_constraints: PageReadRecoveryConstraints = Field(default_factory=PageReadRecoveryConstraints)


class PageReadBatch(BaseModel):
    model_config = ConfigDict(extra="forbid")
    pages: list[PageRead] = Field(min_length=1, max_length=MAX_PAGE_READ_BATCH)
    independent_pages: StrictBool = False
    session_id: str | None = None


def page_read_batch_schema():
    """Expose the browser's mutually exclusive read shapes to tool callers."""
    schema = PageReadBatch.model_json_schema()
    pages = schema["properties"]["pages"]
    normal_kind = {"enum": ["items", "detail", "text"]}
    direct_source = {"type": ["null", "boolean"]}
    direct = {"properties": {"read_kind": normal_kind, "follow_link_text": {"type": "null"},
                             "retain_link_source": direct_source}}
    explicit_url = {"required": ["url"], "properties": {"url": {"type": "string", "minLength": 1}}}
    followed = {"required": ["follow_link_text"],
                "properties": {"follow_link_text": {"type": "string"}, "read_kind": normal_kind,
                               "retain_link_source": {"not": {"const": True}}}}
    listing = {"required": ["read_kind"], "properties": {
        "read_kind": {"const": "listing"}, "follow_link_text": {"type": "null"},
        "retain_link_source": direct_source, "section_heading": {"type": "null"},
    }}
    pages["anyOf"] = [
        {"title": "Read one page or the current tab", "maxItems": 1, "items": direct},
        {"title": "Read explicit URLs or follow observed links", "items": {
            "allOf": [explicit_url, {"anyOf": [direct, followed, listing]}]}},
    ]
    return schema


def can_batch_read_plan(owner, arguments, principal_id):
    """Read-only preflight; invalid/blocked reads keep separate outcomes."""
    from nullion.plugins.browser_plugin.browser_tools import _principal_allows_private_host_navigation
    try:
        batch = PageReadBatch.model_validate(arguments)
        for page in batch.pages:
            # The worker follows one observed link in its own leased tab and
            # checks the destination and redirects before returning evidence.
            if not page.url or page.retain_link_source or page.layout_goal:
                return False
            owner._policy.check_url(page.url,
                allow_private_host=_principal_allows_private_host_navigation(principal_id))
        return batch.independent_pages
    except Exception:
        return False


def compact_page_collection(output):
    """Lossless model projection: retain records/links, elide exact repetitions."""
    import json
    projected = dict(output)
    aliases = {}
    items = []
    for item in output.get('items', ()):
        if not isinstance(item, dict):
            items.append(item)
            continue
        record = {key:value for key,value in item.items() if value not in (None, '', [], {})}
        for alias, target in (('canonical_url','url'), ('link_text','title')):
            if alias in record and target in record and record[alias] == record[target]:
                del record[alias]
                aliases[alias] = target + ' when identical'
        items.append(record)
    if 'items' in output:
        projected['items'] = items
    if aliases:
        projected['field_aliases'] = {**output.get('field_aliases', {}), **aliases}
    documents = []
    for document in output.get('documents', ()):
        if not isinstance(document, dict) or not isinstance(document.get('links'), list):
            documents.append(document)
            continue
        seen, links = set(), []
        for link in document['links']:
            key = json.dumps(link, sort_keys=True, ensure_ascii=False)
            if key not in seen:
                seen.add(key)
                links.append(link)
        documents.append({**document, 'links':links, **({'link_projection':{
            'exact_duplicates_elided':len(document['links'])-len(links),
            'unique_links_retained':len(links)}} if len(links)!=len(document['links']) else {})})
    if 'documents' in output:
        projected['documents'] = documents
    return projected


class BrowserReadFirstPolicy:
    """Request-local native observations, shared by every caller of this plugin.

    History and client identity cannot opt a request into adaptive delegation.
    An opaque objective digest invalidates observations after an amendment.
    """

    def __init__(self):
        import threading
        self._lock = threading.Lock()
        self._observations = {}
        self._read_results = {}
        self._worker_stalls = {}

    @staticmethod
    def key(invocation):
        context = invocation.flow_context or {}
        scope = (invocation.capsule_id or context.get("request_id")
                 or context.get("turn_id") or invocation.invocation_id)
        objective = str(context.get("user_request") or "")
        return (invocation.principal_id, str(scope), hashlib.sha256(objective.encode()).hexdigest())

    def remember(self, invocation, *urls):
        with self._lock:
            now = time.monotonic()
            self._observations = {key: value for key, value in self._observations.items()
                                  if now - value[0] < 600}
            key = self.key(invocation)
            observed = self._observations.get(key, (now, set()))[1]
            observed.update(url for url in urls if isinstance(url, str) and url)
            self._observations[key] = (now, observed)
            while len(self._observations) > 512:
                self._observations.pop(next(iter(self._observations)))

    def contains(self, invocation, url):
        with self._lock:
            remembered_at, urls = self._observations.get(self.key(invocation), (0, ()))
            return time.monotonic() - remembered_at < 600 and url in urls

    def _remember_read_result(self, invocation, urls, result, *, source_kind):
        from copy import deepcopy

        with self._lock:
            now = time.monotonic()
            self._read_results = {key: value for key, value in self._read_results.items() if now - value[0] < 600}
            for url in urls:
                if url:
                    key = (self.key(invocation), url, source_kind)
                    if result is None:
                        self._read_results.pop(key, None)
                    else:
                        self._read_results[key] = (now, deepcopy(result))
            while len(self._read_results) > 512:
                self._read_results.pop(next(iter(self._read_results)))

    def remember_result(self, invocation, result):
        pages = result.output.get("pages", ())
        urls = dict.fromkeys(url for page in pages for url in (page.get("requested_url"), page.get("page_url")))
        # A whole receipt can satisfy a single-page request only when it
        # represents that page. Per-page reuse for batches belongs to reusable_text_pages.
        captured = (result.status == "completed" and not result.error and len(pages) == 1
                    and pages[0].get("status", "completed") == "completed" and not pages[0].get("followed_link"))
        self._remember_read_result(invocation, urls, result if captured else None, source_kind="read")

    def remember_input_excerpt(self, invocation, url, excerpt):
        from nullion.tools import ToolResult

        result = ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "documents": [{"url": url, "text": excerpt}],
        })
        self._remember_read_result(invocation, (url,), result, source_kind="excerpt")

    def read_result(self, invocation, url, *, include_excerpt=False):
        from copy import deepcopy

        with self._lock:
            now = time.monotonic()
            key = self.key(invocation)
            for kind in (("read", "excerpt") if include_excerpt else ("read",)):
                item = self._read_results.get((key, url, kind))
                if item and now - item[0] < 600:
                    return deepcopy(item[1])
        return None

    def invalidate_reads(self, invocation):
        with self._lock:
            scope = self.key(invocation)
            self._read_results = {key:value for key,value in self._read_results.items() if key[0]!=scope}

    def remember_worker_stall(self, invocation, url):
        with self._lock:
            now = time.monotonic()
            self._worker_stalls = {key: stamp for key, stamp in self._worker_stalls.items() if now - stamp < 600}
            key = (self.key(invocation), url)
            self._worker_stalls.pop(key, None)
            self._worker_stalls[key] = now
            if len(self._worker_stalls) > 512:
                self._worker_stalls.pop(next(iter(self._worker_stalls)))

    def worker_stalled(self, invocation, url):
        with self._lock:
            stamp = self._worker_stalls.get((self.key(invocation), url))
        return stamp is not None and time.monotonic() - stamp < 600

    def clear(self, scope=None):
        with self._lock:
            if scope is None:
                self._observations.clear()
                self._read_results.clear()
                self._worker_stalls.clear()
            else:
                self._observations = {key: value for key, value in self._observations.items()
                                      if key[1] != str(scope)}
                self._read_results = {key:value for key,value in self._read_results.items() if key[0][1]!=str(scope)}

                self._worker_stalls = {key: value for key, value in self._worker_stalls.items()
                                       if key[0][1] != str(scope)}


def native_browser_input_choice(read_policy, invocation, task):
    """Ask only from a completed, current-request capture of this exact page."""
    from nullion.tools import ToolResult

    question = task.user_input
    read = read_policy.read_result(invocation, task.url, include_excerpt=True) if read_policy is not None else None
    normalize = lambda value: " ".join(value.split()) if isinstance(value, str) else ""
    quote = normalize(question.evidence_quote) if question is not None else ""
    document = next((doc for doc in read.output.get("documents", [])
                     if doc.get("url") == task.url and quote and quote in normalize(doc.get("text"))), None
                    ) if read is not None and read.status == "completed" else None
    if document is None:
        return ToolResult(invocation.invocation_id, invocation.tool_name, "failed", {
            "reason": "browser_input_evidence_unverified", "executed": False,
        }, "Read the exact source and quote the visible prerequisite before asking.")
    return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
        **question.choice_output(), "page_url": task.url, "adaptive_browser_started": False,
        "source_invocation_id": read.invocation_id,
    })


def browser_task_read_preflight(owner, invocation):
    """Return native page evidence before starting a nested browser agent.

    This is execution policy at the registered tool boundary, not a client
    prompt or another classifier. The primary agent decides what work remains
    after seeing the page. A subsequent invocation may delegate interaction.
    """
    from nullion.artifacts import normalize_artifact_extensions
    from nullion.plugins.browser_plugin.browser_tools import _fail
    context = invocation.flow_context or {}
    extensions = set()
    for name in ("artifact_extensions", "required_artifact_extensions", "requested_artifact_extensions"):
        values = context.get(name) or ()
        extensions.update(normalize_artifact_extensions((values,) if isinstance(values, str) else values))
    supplied_only = context.get("_runtime_supplied_only") is True
    wants_image = ".png" in extensions and context.get("source_artifact_delivery_requested") is True
    if wants_image and not supplied_only:
        return None  # A scoped read cannot delegate to a worker with unrestricted navigation.
    url = invocation.arguments["url"]
    adaptive = invocation.arguments.get('execution_kind') == 'adaptive_interaction'
    urls = list(dict.fromkeys([url, *(invocation.arguments.get("read_urls") or [])]))
    if len(urls) > 1 and (adaptive or invocation.arguments.get("independent_pages") is not True):
        return _fail(invocation, "Multiple source reads require an explicit independent read plan.",
            {"reason":"invalid_tool_arguments","executed":False})
    readiness = {name: invocation.arguments[name] for name in ("ready_text", "ready_selector")
                 if invocation.arguments.get(name)}
    interaction_reason = invocation.arguments.get('interaction_reason')
    if (not supplied_only and adaptive and isinstance(interaction_reason, str) and interaction_reason.strip()
            and not readiness and owner._read_first_policy.contains(invocation, url)):
        return None
    read = replace(invocation, tool_name="browser_read_pages", arguments={
        "pages": [{"url": source, "read_kind": "text", **(readiness if source == url else {})} for source in urls],
        "independent_pages": len(urls) > 1},
        flow_context={**context, "_native_preflight_readiness": bool(readiness)})
    # A prior read can only satisfy readiness if it checked the same condition.
    result = owner._read_first_policy.read_result(invocation, url) if len(urls) == 1 else None
    if result is not None and readiness and not any(
            page.get("status") == "completed" and url in (page.get("requested_url"), page.get("page_url"))
            and (not page.get("followed_link") or page.get("page_url") == url)
            and (checked := page.get("readiness") or {}).get("verified_in_capture") is True
            and all(checked.get(name.removeprefix("ready_")) == value for name, value in readiness.items())
            for page in result.output.get("pages", ())):
        result = None
    reused = result is not None
    if result is None:
        result = owner.browser_read_pages(read)
    source_invocation_id = result.invocation_id
    if reused:
        result.response_requirements = {**(result.response_requirements or {}),
            "_native_reused_observation": {"same_request": True, "external_read_executed": False,
                "source_invocation_id": source_invocation_id}}
    result.invocation_id = invocation.invocation_id
    # Failed reads are evidence too: after inspecting a native failure the
    # primary may choose another controller. Pending consent/cancellation must
    # never unlock adaptive execution.
    from nullion.source_observation_contract import browser_preflight_interrupted

    pages = result.output.get("pages", ())
    interrupted = browser_preflight_interrupted(result.output)
    if not interrupted:
        owner._read_first_policy.remember(invocation, url)
    result.tool_name = invocation.tool_name
    if result.status != 'completed':
        # A native read may have run, but the requested delegated interaction
        # has not. Do not classify a preflight failure as an uncertain write.
        result.output.update(executed=False, execution_scope='delegated_interaction')
    continuation = {
        "tool_name": invocation.tool_name,
        "url": url,
        "execution_kind": "adaptive_interaction",
        "condition": "requested_evidence_requires_interaction",
    }
    if not interrupted and len(pages) == 1 and pages[0].get("status") == "completed":
        observed_url = pages[0].get("page_url")
        if isinstance(observed_url, str):
            continuation["native_step"] = {"tool_name": "browser_snapshot", "arguments": {"url": observed_url}}
    continuation["guidance"] = (
        "Only a text read ran. If the answer needs several actions, use adaptive_interaction with the whole "
        "task and max_steps, and supply interaction_reason naming the values to set. For one known control, use "
        "native_step with known ready_text or ready_selector, then click the matching element_id. "
        "Resolve an invalid URL first. Choose relevant "
        "observed links and read their exact URLs with browser_read_pages before delegating a worker. "
        "Use clarify for quoted missing input."
    )
    if supplied_only:
        continuation = {"execution_kind": "read", "guidance": "Use only the supplied pages."}
        if wants_image:
            continuation.update(
                native_step={"tool_name": "browser_navigate", "arguments": {"url": url}},
                guidance="Open the supplied page with native_step, then call browser_screenshot for that page.",
            )
    result.output.update(completion_scope="tool_step", strategy={
        "kind": "native_read_preflight", "adaptive_browser_started": False,
        "read_reused":reused, "source_invocation_id":source_invocation_id,
        "continuation": {} if interrupted else continuation,
    })
    return result


def _interaction_urls(rows, *fields):
    return {value for row in rows if isinstance(row, dict) for field in fields
            if isinstance(value := row.get(field), str) and value}


def browser_interaction_discovery_required(invocation):
    from nullion.tools import ToolResult

    return ToolResult(invocation.invocation_id, invocation.tool_name, "failed", {
        "reason": "browser_interaction_source_not_observed", "executed": False,
        "recovery": {"kind": "discover_source", "tool_names": ["web_search", "browser_read_pages"],
            "instruction": "Read the candidate public page first. Then use the exact URL returned by that observation."},
    }, "This interactive target needs a completed discovery or an open-page observation.")


def observed_interaction_url(url, *, request, results):
    """Match the exact entry URL to a user URL or a native discovery receipt."""
    from nullion.search_coverage import discovered_source_rows
    from nullion.task_frames import extract_url_target

    observed = {target.value for token in (request or "").split()
                if "://" in token and (target := extract_url_target(token))}
    if url in observed:
        return True
    for result in results:
        output = result.output
        if result.status != "completed" or not isinstance(output, dict):
            continue
        kind = output.get("result_kind")
        if result.tool_name == "web_search" and kind == "public_search_results":
            observed.update(_interaction_urls(discovered_source_rows(output) or (), "url", "canonical_url"))
        elif result.tool_name.startswith("browser_"):
            if kind == "browser_page_collection" and result.tool_name in {"browser_read_pages", "browser_run_task"}:
                # Independent reads can finish in any order. Only a source
                # grounded before this batch can establish its final URL.
                destinations = [page for page in output.get("pages", ())
                    if isinstance(page, dict) and page.get("status") == "completed"
                    and isinstance(original := page.get("requested_url"), str)
                    and (original in observed or original == page.get("page_url"))]
                observed.update(_interaction_urls(destinations, "page_url"))
                for document in output.get("documents", ()):
                    if isinstance(document, dict):
                        observed.update(_interaction_urls(document.get("links", ()), "url"))
                observed.update(_interaction_urls(output.get("items", ()), "url", "canonical_url"))
            observed.update(_interaction_urls(output.get("links", ()), "url"))
            snapshot = output.get("snapshot")
            if isinstance(snapshot, dict):
                observed.update(_interaction_urls(snapshot.get("elements", ()), "href"))
                observed.update(_interaction_urls(snapshot.get("heading_links", ()), "url"))
                observed.update(_interaction_urls(snapshot.get("embedded_documents", ()), "url"))
        if url in observed:
            return True
    return False


def opened_page_url(url, *, results):
    """Whether this request already tried to open the exact page."""
    from nullion.source_observation_contract import browser_preflight_interrupted

    return any(
        url in (row.get("requested_url"), row.get("page_url"))
        for result in results
        if result.tool_name.startswith("browser_") and isinstance(result.output, dict)
        and not browser_preflight_interrupted(result.output)
        for row in (result.output, *(result.output.get("pages") or ())) if isinstance(row, dict)
    )


def _text_room(request):
    """How much text this read keeps. A narrower read that was asked for stays narrow."""
    return MAX_WHOLE_TEXT_CHARS if request.max_text_chars == MAX_PAGE_TEXT_CHARS else request.max_text_chars


def _page_read_batch_for_invocation(invocation):
    batch = PageReadBatch.model_validate(invocation.arguments)
    context = invocation.flow_context or {}
    if (context.get("_public_research_page_read") is not True
            or context.get("browser_session_id") or batch.session_id not in {None, "default"}):
        return batch
    # Capture a long public page once, alone or in a batch. The writer still receives
    # bounded evidence windows, and callers can request a narrower capture explicitly.
    return batch.model_copy(update={"pages": [
        page if (page.read_kind != "text" or not page.url or page.selector or page.follow_link_text
                 or "max_text_chars" in page.model_fields_set)
        else page.model_copy(update={"max_text_chars": MAX_PAGE_TEXT_CHARS}) for page in batch.pages]})


def _snapshot_context(context):
    return context.get("flow_kind") != "live_tracker" and not any(
        context.get(key) for key in ("scheduled_task_run", "prepare_live_observation", "_listing_candidate_capture"))


def _public_snapshot_url(url):
    from nullion.plugins.browser_plugin.browser_policy import _is_private_host
    from nullion.search_coverage import public_source_url

    parsed = public_source_url(url)
    return parsed is not None and not _is_private_host(parsed.hostname)


def _snapshot_options(page):
    return TextSnapshotOptions.model_validate(
        page.model_dump(exclude={"url", "read_kind", "research_query"}, exclude_defaults=True, exclude_none=True))


def reusable_text_pages(owner, invocation, receipts):
    """Select compatible completed text captures from the current browser session."""
    from copy import deepcopy
    from nullion.tools import ReadBatchReuse

    context = invocation.flow_context or {}
    if not _snapshot_context(context):
        return None
    try:
        batch = _page_read_batch_for_invocation(invocation)
    except ValueError:
        return None
    if not batch.independent_pages and len(batch.pages) > 1:
        return None

    def allowed(url):
        return _public_snapshot_url(url) and owner._policy.is_allowed(url)

    if any(page.read_kind != "text" or page.research_query is not None or not allowed(page.url) for page in batch.pages):
        return None
    try:
        for page in batch.pages:
            _snapshot_options(page)
    except ValidationError:
        return None

    session_id = owner._session_id(invocation)
    pages = {}
    seen = set()
    receipts = tuple(receipts)

    def read_identity(receipt, index, page):
        constraints = ((receipt.response_requirements or {}).get("_native_page_read_constraints") or {}).get(
            str(index), page.get("read_constraints", {}))
        selector = constraints.get("selector") if isinstance(constraints, dict) else None
        return constraints, (page.get("requested_url"), selector if isinstance(selector, str) else None)

    direct = {read_identity(receipt, index, page)[1] for receipt in receipts
              for index, page in enumerate(receipt.output.get("pages") or ()) if not page.get("reused_from")}
    # Only native receipts from the same request and browser session reach here.
    for receipt in reversed(receipts):
        output = receipt.output
        requirements = receipt.response_requirements or {}
        if (output.get("result_kind") not in {"browser_page_collection", "user_choice_required"}
                or output.get("session_id") != session_id
                or any(requirements.get(key) for key in ("_native_reused_observation", "_native_scheduled_source_artifact"))):
            continue
        attempts = []
        windows = defaultdict(list)
        for page_index, captured in enumerate(output.get("pages", ())):
            constraints, identity = read_identity(receipt, page_index, captured)
            if captured.get("read_kind") == "text" and not captured.get("reused_from"):
                attempts.append((page_index, captured, constraints, identity))
        concurrent = Counter(identity for _, _, _, identity in attempts) if (output.get("parallel_limit") or 1) > 1 else {}
        for page_index, captured, constraints, identity in reversed(attempts):
            if identity in seen:
                continue
            seen.add(identity)
            # Ordered rows are in attempt order. For concurrent duplicates,
            # there is no reliable ordering between a success and a failure.
            if (concurrent.get(identity, 0) > 1 or captured.get("followed_link")
                    or (captured.get("readiness") or {}).get("condition_verified")
                    or not allowed(captured.get("page_url"))):
                continue
            try:
                TextSnapshotOptions.model_validate(constraints)
            except ValidationError:
                continue
            if captured.get("status") != "completed":
                # A larger text window cannot help an empty read. Keep
                # the failure receipt, never a document or a verified source.
                if (captured.get("status") == "failed" and captured.get("failure_reason") == "source_empty"
                        and identity == (captured["page_url"], None)):
                    for index, request in enumerate(batch.pages):
                        if index not in pages and request.url == identity[0] and not request.selector:
                            pages[index] = {**deepcopy(captured), "reused_from": {
                                "invocation_id": receipt.invocation_id, "page_index": page_index}}
                continue
            capture_id = captured.get("capture_id")
            document_matches = [(i, doc) for i, doc in enumerate(output.get("documents", ()))
                                if capture_id and doc.get("capture_id") == capture_id]
            if len(document_matches) != 1:
                continue
            doc_index, document = document_matches[0]
            text, length = document.get("text"), document.get("text_length")
            if (not isinstance(text, str) or (not text.strip() and not (document.get("atomic_text_capture") is True
                    and text == "" and length == 0))
                    or type(length) is not int or length < len(text)
                    or document.get("truncated") is not (length > len(text))
                    or document.get("detail_extraction") or document.get("listing_snapshot_status")
                    or document.get("listing_candidate_capture") or document.get("captured_text_offset")):
                continue
            for index, request in enumerate(batch.pages):
                # A page that moved answers for the address it reached, unless
                # that address had its own read.
                moved = (request.url == captured["page_url"]
                         and (request.url, request.selector) not in direct)
                if (index in pages or not (moved or request.url == captured.get("requested_url"))
                        or request.selector != document.get("selector")
                        or min(length, _text_room(request)) > len(text)):
                    continue
                original = {"invocation_id": receipt.invocation_id, "page_index": page_index,
                            "document_index": doc_index}
                pages[index] = {**deepcopy(captured), "reused_from": original, "shared_capture": True}
                windows[capture_id].append((_text_room(request), index, document))
        # Recompute ownership within each source receipt. The widest window
        # may be a redirected alias, even when the original page is absent.
        for group in windows.values():
            width, index, document = max(group, key=lambda row: row[0])
            page = pages[index]
            del page["shared_capture"]
            page["data"] = {**deepcopy(document), "reused_from": page["reused_from"],
                            "text": document["text"][:width], "truncated": document["text_length"] > width}
        if len(pages) == len(batch.pages):
            break
    return ReadBatchReuse(session_id, pages) if pages else None


async def _try_learned_layout(backend, session, request, url, policy, allow_private, deadline):
    discover = getattr(backend, "propose_layout", None)
    if not request.layout_goal or discover is None:
        return None, None, None
    remaining = min(LISTING_EXTRACTION_TIMEOUT_SECONDS, deadline - time.monotonic() - 4)
    diagnostic = {"status": "unavailable"}
    try:
        async with asyncio.timeout(max(0, remaining)):
            schema, diagnostic = await discover(session, request, url, remaining)
            if schema is None:
                return None, None, diagnostic
            limit = request.max_items if request.read_kind == "items" else 1
            capture = await backend.run_js(session, item_schema_snapshot(schema, request.selector, limit, include_row=True))
            if request.read_kind == "items":
                result = extract_item_schema(capture, policy, allow_private=allow_private)
                if isinstance(result, dict):
                    rows = result.get("items", [])
                    diagnostic.update(candidate_rows=len(rows), linked_rows=sum(bool(row.get("url")) for row in rows))
                if not listing_layout_matches(result, url, limit):
                    result = None
                elif (len(result["items"]) < request.layout_min_items
                      or len({row["url"] for row in result["items"]}) != len(result["items"])):
                    result = None
            else:
                result = rendered_detail_record(capture, policy, allow_private=allow_private,
                                                expected_heading=request.expected_heading)
                if result is not None and (result["url"] != url or not any(
                        result["record"].get(field) for field in ("price", "availability", "description", "date_time", "venue"))):
                    result = None
    except Exception as error:
        diagnostic.update(status="unverified", error_type=type(error).__name__)
        return None, None, diagnostic
    diagnostic["status"] = "completed" if result is not None else "unverified"
    return result, schema, diagnostic


# Text-only tabs on several sites. Each one is a separate leased browser tab.
MAX_PUBLIC_PAGE_PARALLELISM = 5
MAX_PAGES_PER_SITE = 2
# A search engine sees every link of its own that opens, whatever site it leads to.
MAX_LINKS_PER_ENGINE = 3
# Once one listing covers the question, or the search results are read, other sources get this long to add to it.
COVERED_BATCH_GRACE_SECONDS = 3


def _page_sites(batch, result_sites=None):
    """The site each page loads from, or None when the URLs cannot be compared.

    A search engine's result link forwards to the site shown with that result.
    An engine link without one counts toward the engine itself.
    """
    try:
        sites = [(result_sites or {}).get(page.url) or urlsplit(page.url).hostname for page in batch.pages]
    except ValueError:
        return None  # Leave invalid URLs to the individual page handler.
    return None if None in sites else [site.removeprefix('www.') for site in sites]


def _page_parallelism(batch, public_text, result_sites=None):
    if not batch.independent_pages:
        return 1
    # Only independent public text captures use more than two slots. Keep dependent
    # controls and signed-in sessions at their existing limits, and never open more
    # than two pages of one site at once.
    if public_text and len(batch.pages) >= 3 and all(p.url and p.read_kind == 'text' for p in batch.pages):
        if sites := _page_sites(batch, result_sites):
            slots = sum(min(count, MAX_PAGES_PER_SITE) for count in Counter(sites).values())
            return max(2, min(slots, MAX_PUBLIC_PAGE_PARALLELISM))
    return 2


async def execute_page_batch(backend, policy, batch, *, parent_session, invocation_id, reused_pages,
                             allow_private, flow_context, budget, is_cancelled=lambda: False,
                             on_progress=None, register_session=None, forget_session=None, principal_id=None, on_result=None,
                             focus_public_text=False, share_snapshots=True):
    from nullion.plugins.browser_plugin.browser_tools import (
        _browser_failure_output, _browser_extract_items_script, _browser_extract_detail_script,
    )
    from nullion.search_coverage import sent_to_service_address, source_authentication_redirect
    from nullion.evidence_alignment import same_publisher
    from .browser_config import carried_result_url, configured_search_term, search_link_engine

    completed_reads = set()
    verified_link_sources = []
    result_sites = flow_context.get('_search_result_sites')
    parallelism = _page_parallelism(batch, focus_public_text, result_sites)
    semaphore = asyncio.Semaphore(parallelism)
    # Wait for the site before taking a slot, so one site cannot hold up the others.
    page_sites = _page_sites(batch, result_sites) if parallelism > 2 else None
    site_slots = defaultdict(lambda: asyncio.Semaphore(MAX_PAGES_PER_SITE))
    use_public_dispatch = (batch.independent_pages and len(batch.pages) > 1
                           and getattr(backend, "uses_leased_public_tabs", False) is True)
    # Redirects are known only after navigation. Share one successful capture
    # within this batch, keeping a navigation receipt for each requested URL.
    capture_locks = defaultdict(asyncio.Lock)
    captures = {}
    share = (share_snapshots and focus_public_text and batch.independent_pages and len(batch.pages) > 1
             and _snapshot_context(flow_context))
    verified_reads = {}
    layout_diagnostics = {}
    page_timings = {}
    batch_started = time.monotonic()
    batch_deadline = batch_started + budget
    coverage_need = flow_context.get('_listing_coverage_need') if batch.independent_pages else None
    covered_at = None
    refusing_engines = set()
    link_slots = defaultdict(lambda: asyncio.Semaphore(MAX_LINKS_PER_ENGINE))

    def engine_of(page):
        """The engine of a result page. Its links lead to other sites, so they do not count."""
        return urlsplit(page.url).netloc if page.url and configured_search_term(page.url) else None


    async def read(index, request):
        nonlocal covered_at
        # The current tab is retained when no URL is supplied. Explicit
        # page reads use task-owned tabs, leaving the user's current tab.
        session = parent_session if request.url is None else parent_session + "-read-" + hashlib.sha256(
            f"{invocation_id}:{index}".encode()).hexdigest()[:12]
        owns_tab = session != parent_session
        def auth_failure():
            return {"status": "failed", "requested_url": request.url, "read_kind": request.read_kind,
                    "failure_reason": "source_authentication_required"}

        async with (nullcontext() if use_public_dispatch else semaphore), AsyncExitStack() as stack:
            if request.url and search_link_engine(request.url) in refusing_engines:
                # It just showed a check behind another link. The next engine finds other sources instead.
                return {"status": "failed", "requested_url": request.url, "read_kind": request.read_kind,
                        "error": "Not opened. This search engine just asked for a check.", "failure_reason": "search_check",
                        "failure_scope": "invocation"}
            if engine_of(request) in refusing_engines:
                # It just answered HTTP 429, so another search can only prolong the refusal.
                return {"status": "failed", "requested_url": request.url, "read_kind": request.read_kind,
                        "error": "Not opened. This search engine just refused another search.", "failure_reason": "source_error",
                        "failure_scope": "source", "status_code": 429}
            read_started = time.monotonic()
            timing = page_timings[index] = {'queue_ms': round((read_started - batch_started) * 1000),
                                           'navigation_ms': 0}

            async def observe_load():
                if not (request.ready_selector or request.ready_text):
                    wait = getattr(backend, 'wait_for_document_load', None)
                    if wait is not None:
                        # Preserve time for capture even if an asset stalls.
                        await wait(session, min(DOCUMENT_READY_SECONDS, (batch_deadline - time.monotonic()) / 2))
                        if engine_of(request):
                            await settled_results(backend, session, min(SEARCH_RELOAD_SECONDS, (batch_deadline - time.monotonic()) / 2))
                            await wait(session, min(DOCUMENT_READY_SECONDS, (batch_deadline - time.monotonic()) / 2))

            async def navigate(url):
                navigation_started = time.monotonic()
                try:
                    await backend.navigate(session, url)
                    await observe_load()
                finally:
                    timing['navigation_ms'] += round((time.monotonic() - navigation_started) * 1000)

            followed_link = None
            listing_snapshot = None
            extract_listing = None
            listing_schema_status = None
            detail_schema_status = None
            learned_schema = None
            learned_detail_schema = None
            try:
                if owns_tab:
                    # Register the exact owned tab before creation. A
                    # cancelled/failed close remains eligible for the
                    # existing scope cleanup; no global tab sweep is used.
                    if register_session is not None:
                        register_session(session)
                    inherit = getattr(backend, "share_session_context", None)
                    if inherit is not None:
                        import inspect
                        pending_context = inherit(parent_session, session)
                        if inspect.isawaitable(pending_context):
                            await pending_context
                    await navigate(request.url)
                    completed_reads.add("browser_navigate")
                current_url = await _read_browser_location(backend, session)
                if request.url is None and current_url == "about:blank":
                    return {"status": "failed", "requested_url": None, "read_kind": request.read_kind,
                            "page_url": current_url, "failure_reason": "source_not_ready",
                            "error": "No page is open in this session. Use retained evidence or read an explicit URL."}
                policy.check_url(current_url, allow_private_host=allow_private)
                if not owns_tab:
                    await observe_load()
                    current_url = await _read_browser_location(backend, session)
                    policy.check_url(current_url, allow_private_host=allow_private)
                if source_authentication_redirect(request.url, current_url):
                    return auth_failure()
                key = None
                if (share and request.read_kind == "text" and not request.selector
                        and _public_snapshot_url(request.url) and _public_snapshot_url(current_url)):
                    try:
                        options = _snapshot_options(request)
                    except ValidationError:
                        pass  # A constrained read needs its own observation.
                    else:
                        key = (current_url, options.max_text_chars, request.research_query)
                        await stack.enter_async_context(capture_locks[key])
                        if key in captures:
                            receipt = dict(captures[key], requested_url=request.url, shared_capture=True)
                            verified_reads[index] = receipt
                            return receipt
                if request.follow_link_text:
                    source_url = current_url
                    from nullion.plugins.browser_plugin.press_guard import link_script as link_script_for_press

                    link_script = observed_link_script(request.follow_link_text)
                    link_deadline = time.monotonic() + 5
                    observation = await backend.run_js(session, link_script)
                    while (isinstance(observation, dict) and observation.get("url") == source_url
                           and observation.get("links") == [] and time.monotonic() < link_deadline):
                        await asyncio.sleep(0.25)
                        observation = await backend.run_js(session, link_script)
                    if not isinstance(observation, dict) or observation.get("url") != source_url:
                        return {"status": "failed", "failure_scope": "invocation", "requested_url": request.url, "page_url": source_url,
                            "read_kind": request.read_kind, "failure_reason": "source_context_unverified"}
                    links = observation.get("links")
                    if verification := request.retain_link_source:
                        from nullion.browser_verified_records import verified_page_capture

                        script = verified_items_script("{}", selector=verification.selector, verification=verification)
                        source = await backend.run_js(session, script)
                        if isinstance(source, dict) and source.get("url") == source_url:
                            captured = verified_page_capture(page_url=source_url, capture_time=time.time(),
                                context=source.get("verified_context"), rows=source.get("verified_records") or (),
                                fields=verification.fields)
                            if captured:
                                verified_link_sources.append(captured)
                    if not isinstance(links, list) or len(links) != 1:
                        return {"status": "failed", "failure_scope": "invocation", "requested_url": request.url, "page_url": source_url,
                            "read_kind": request.read_kind,
                            "failure_reason": "source_link_ambiguous" if links else "source_link_unavailable"}
                    destination = links[0]
                    policy.check_url(destination, allow_private_host=allow_private)
                    held = await backend.run_js(session, link_script_for_press(destination))
                    if isinstance(held, dict):
                        return {"status": "failed", "failure_scope": "invocation", "requested_url": request.url, "page_url": source_url,
                            "read_kind": request.read_kind, "failure_reason": "link_can_buy_book_cancel_or_send",
                            "control": held.get("control")}
                    followed_link = {"source_url": source_url, "destination_url": destination}
                    await navigate(destination)
                    current_url = await _read_browser_location(backend, session)
                    policy.check_url(current_url, allow_private_host=allow_private)
                    if source_authentication_redirect(destination, current_url):
                        return auth_failure()
                readiness_verified_in_capture = False
                if request.ready_selector:
                    await backend.wait_for(session, request.ready_selector, None, None, 5)
                    completed_reads.add("browser_wait_for")
                if request.ready_text:
                    await backend.wait_for(session, None, None, request.ready_text, 5)
                    completed_reads.add("browser_wait_for")
                if request.ready_selector or request.ready_text:
                    current_url = await backend.run_js(session, "() => location.href")
                    policy.check_url(current_url, allow_private_host=allow_private)
                requested_destination = followed_link["destination_url"] if followed_link else request.url
                if source_authentication_redirect(requested_destination, current_url):
                    return auth_failure()
                detail_failure = None
                listing_attempted = request.read_kind == "listing"
                if listing_attempted:
                    requested_count = "max_items" in request.model_fields_set
                    limit = request.max_items if requested_count else 6
                    script = listing_snapshot_script(request.selector)
                    minimum = max(2, limit if requested_count else 3)
                    deadline = time.monotonic() + 1.2
                    while True:
                        capture = parse_linked_listing(await backend.run_js(session, script), limit)
                        same_page = isinstance(capture, dict) and capture.get("url") == current_url
                        if same_page and capture.get("observed_count", 0) >= minimum:
                            break
                        if not same_page or time.monotonic() >= deadline:
                            request = request.model_copy(update={"read_kind": "text"})
                            break
                        # Layout and entrance transitions can briefly hide already loaded rows.
                        await asyncio.sleep(.15)
                if request.read_kind == "listing":
                    from nullion.redaction import redact_text

                    links = [{**row, "text": redact_text(row["text"])} for row in capture["links"]]
                    data = {"url": current_url, "links": links, "listing_snapshot": {
                        "count": len(links), "requested_count": limit if requested_count else None,
                        "outcome_ids": request.listing_outcome_ids}}
                elif request.read_kind == "items":
                    linked = (request.model_fields_set == {"url"} and request.url == current_url
                              and current_url in (flow_context.get("_linked_read_urls") or ())
                              and not flow_context.get("_public_research_page_read") and _public_snapshot_url(current_url))
                    supplied = (flow_context.get("_supplied_page_content") is True and len(batch.pages) == 1
                                and request.model_fields_set == {"url"} and request.url == current_url
                                and owns_tab and _public_snapshot_url(current_url))
                    document = None

                    async def read_items(script):
                        nonlocal document
                        if not supplied:
                            return await backend.run_js(session, script)
                        # Capture both views in the same JS evaluation, including learned
                        # or semantic layouts. Never join records by page URL.
                        content = text_links_script(capture_text=True, include_links=False)
                        combined = f"""() => {{
                            const rows = {browser_read_expression(script)};
                            try {{
                                const page = ({content})();
                                return {{rows, page}};
                            }} catch {{ return {{rows}}; }}
                        }}"""
                        document = None
                        result = await backend.run_js(session, combined)
                        if not isinstance(result, dict) or "rows" not in result:
                            return result
                        document = result.get("page")
                        return result["rows"]

                    schema = request.item_schema
                    if not (schema or request.follow_link_text or request.section_heading or request.verify_records) and owns_tab:
                        schema = await asyncio.to_thread(recall_listing_layout, principal_id, current_url, request.selector)
                    data = None
                    if schema:
                        if request.virtual_scroll:
                            options = request.virtual_scroll
                            script = virtual_items_snapshot(schema, request.selector or options.container_selector,
                                                            request.max_items, options)
                            capture = await backend.run_js(session, script)
                            data = extract_virtual_items(capture, policy, request.max_items, allow_private=allow_private)
                        else:
                            script = item_schema_snapshot(schema, request.selector, request.max_items,
                                                          include_row=request.item_schema is None)
                            capture = await read_items(script)
                            data = extract_item_schema(capture, policy, allow_private=allow_private)
                        if request.item_schema is None:
                            if listing_layout_matches(data, current_url, request.max_items):
                                listing_schema_status = "reused"
                            else:
                                listing_schema_status = "layout_unverified"
                                data = None
                    candidate_capture = (flow_context.get("_listing_candidate_capture") is True
                        and len(batch.pages) == 1 and not (request.verify_records or request.follow_link_text
                            or request.selector or request.section_heading or request.ready_selector
                            or request.ready_text or request.item_schema))
                    if data is None and request.item_schema is None:
                        script = _browser_extract_items_script(max_items=request.max_items, selector=request.selector,
                            section_heading=request.section_heading, listing_candidates=candidate_capture)
                        if request.verify_records:
                            script = verified_items_script(script, selector=request.selector, verification=request.verify_records)
                        if ((linked or flow_context.get("_public_research_page_read") is True)
                                and not (request.selector or request.section_heading or request.verify_records)):
                            metadata_script = text_links_script(capture_metadata=True, capture_text=linked)
                            script = f"(() => ({{...({script}), event_page: ({metadata_script})()}}))()"
                        if not (request.section_heading or request.verify_records or request.follow_link_text):
                            data, semantic = await read_semantic_listing(
                                read_items, script, policy,
                                selector=request.selector, limit=request.max_items, allow_private=allow_private,
                                expected_url=current_url,
                            )
                            if semantic:
                                listing_schema_status = "semantic"
                        else:
                            data = await backend.run_js(session, script)
                    if request.verify_records and isinstance(data, dict) and data.get("verified_context") is None:
                        return {"status": "failed", "failure_scope": "invocation", "requested_url": request.url, "page_url": current_url,
                                "read_kind": "items", "failure_reason": "source_context_unverified"}
                    if not isinstance(data, dict) or not isinstance(data.get("items"), list):
                        raise ValueError("Page item extraction returned an invalid result")
                    if (data.get("coverage") or {}).get("scope_found") is False:
                        return {"status": "failed", "failure_scope": "invocation", "page_url": current_url, "requested_url": request.url,
                            "failure_reason": "source_scope_missing", "coverage": data.get("coverage"),
                            "read_kind": request.read_kind}
                    if data.get("url") == current_url and isinstance(event_page := data.pop("event_page", None), dict):
                        parse_page_references(event_page)
                        evidence = await _structured_page_evidence(event_page, current_url)
                        if (linked and evidence.get("publisher_article") and not evidence.get("publisher_collection")
                                and isinstance(body := event_page.get("text"), str) and body.strip()):
                            data["article_document"] = {
                                **evidence, "url": current_url, "document_title": event_page.get("document_title"),
                                "text": body[:_text_room(request)], "text_length": len(body),
                                "truncated": len(body) > _text_room(request), "atomic_text_capture": True,
                            }
                        if not linked and (events := evidence.get("structured_event_records")):
                            destinations = {row["url"] for row in events}
                            data["event_document"] = {**evidence, "url": current_url,
                                "document_title": event_page["document_title"],
                                "links": [row for row in event_page["links"] if row["url"] in destinations]}
                    if candidate_capture and listing_schema_status not in {"reused", "semantic"} and data.get("url") == current_url:
                        data["listing_candidate_capture"] = True
                    if request.layout_goal and listing_schema_status not in {"reused", "semantic"}:
                        learned, learned_schema, layout_diagnostic = await _try_learned_layout(
                            backend, session, request, current_url, policy, allow_private, batch_deadline)
                        layout_diagnostics[index] = layout_diagnostic
                        if learned is not None:
                            if event_document := data.get("event_document"):
                                learned["event_document"] = event_document
                            data = learned
                            listing_schema_status = "learned"
                    if (isinstance(document, dict) and document.get("url") == current_url == data.get("url")
                            and isinstance(body := document.get("text"), str) and body.strip()):
                        data["page_document"] = {
                            **(data.get("event_document") or {}), "url": current_url,
                            "document_title": document.get("document_title"), "text": body[:_text_room(request)],
                            "text_length": len(body), "truncated": len(body) > _text_room(request),
                            "atomic_text_capture": True,
                        }
                elif request.detail_schema is not None:
                    capture = await backend.run_js(session, item_schema_snapshot(request.detail_schema, request.selector, 1))
                    data = rendered_detail_record(capture, policy, allow_private=allow_private,
                                                  expected_heading=request.expected_heading)
                    if data is None or data["url"] != current_url:
                        return {"status": "failed", "failure_scope": "invocation", "requested_url": request.url, "page_url": current_url,
                                "read_kind": "detail", "failure_reason": "source_scope_missing"}
                elif request.read_kind == "detail":
                    script = _browser_extract_detail_script(selector=request.selector,
                        expected_heading=request.expected_heading, match_document_title=True)
                    heading_deadline = time.monotonic() + 5
                    data = None
                    if owns_tab and (cached_detail := await asyncio.to_thread(
                            recall_detail_layout, principal_id, current_url, request.selector)):
                        capture = await backend.run_js(session, item_schema_snapshot(cached_detail, request.selector, 1))
                        record = rendered_detail_record(capture, policy, allow_private=allow_private,
                                                        expected_heading=request.expected_heading)
                        if (record is not None and record["url"] == current_url
                                and any(record["record"].get(field) for field in
                                        ("price", "availability", "description", "date_time", "venue"))):
                            data = record
                            detail_schema_status = "reused"
                    if data is None:
                        data, semantic = await read_semantic_detail(
                            lambda read_script: backend.run_js(session, read_script), script, policy,
                            selector=request.selector, allow_private=allow_private, expected_url=current_url,
                            expected_heading=request.expected_heading,
                        )
                        if semantic:
                            detail_schema_status = "semantic"
                    while (request.expected_heading and isinstance(data, dict)
                           and data.get("reason") in {"expected_detail_heading_missing", "scope_not_found"}
                           and time.monotonic() < heading_deadline):
                        await asyncio.sleep(0.25)
                        data = await backend.run_js(session, script)
                    if request.layout_goal and not detail_schema_status:
                        learned, detail_plan, layout_diagnostic = await _try_learned_layout(
                            backend, session, request, current_url, policy, allow_private, batch_deadline)
                        layout_diagnostics[index] = layout_diagnostic
                        if learned is not None:
                            record = data.get("record", {}) if isinstance(data, dict) else {}
                            # Keep any stronger evidence from the ordinary reader. New fields fill genuine gaps.
                            if not record.get("title") or record["title"] == learned["record"]["title"]:
                                learned["record"].update({key: value for key, value in record.items() if value not in (None, "", [])})
                                data = learned
                                detail_schema_status = "learned"
                                learned_detail_schema = detail_plan
                            else:
                                layout_diagnostic["status"] = "subject_mismatch"
                    if not isinstance(data, dict):
                        raise ValueError("Page detail extraction returned an invalid result")
                    if data.get("ok") is False:
                        if request.expected_heading:
                            return {"status": "failed", "failure_scope": "invocation", "requested_url": request.url, "page_url": current_url,
                                "read_kind": "detail", "failure_reason": data.get("reason")}
                        # The same authorized DOM can still expose text. Keep
                        # this failure as provenance, not a completed detail.
                        detail_failure = {"ok": False, "reason": data.get("reason")}
                        request = request.model_copy(update={"read_kind": "text"})
                if request.read_kind == "text":
                    guarded = bool(flow_context.get("_native_preflight_readiness")
                                   and (request.ready_selector or request.ready_text))
                    candidate_capture = bool(flow_context.get("_listing_candidate_capture"))
                    if (flow_context.get("_browser_listing_extraction") is True and not listing_attempted
                            and not (request.selector or request.follow_link_text or guarded)
                            and getattr(backend, "listing_extraction_available", False)):
                        extract_listing = backend.extract_listing
                    capture_script = text_links_script(request.selector, capture_text=True,
                        capture_sections=True,
                        capture_metadata=flow_context.get("_public_research_page_read") is True and not request.selector,
                        capture_listing_details=extract_listing is not None,
                        notice_shell=not (request.ready_selector or request.ready_text or engine_of(request)
                                          or search_link_engine(request.url or "")),
                        ready_selector=request.ready_selector if guarded else None,
                        ready_text=request.ready_text if guarded else None,
                        listing_candidates=listing_attempted or candidate_capture
                            or flow_context.get('_browser_listing_extraction') is True)
                    pdf = getattr(backend, 'captured_pdf', None)
                    links = None
                    if (owns_tab and pdf and flow_context.get('_public_research_page_read') is True
                            and not (request.selector or request.ready_selector or request.ready_text)):
                        links = await pdf(session, current_url, _text_room(request))
                    if links is None:
                        links = await filled_capture(
                            backend, session, capture_script, observe_load, (batch_deadline - time.monotonic()) / 2)
                        if isinstance(links, dict) and links.pop("looked_again", False):
                            # The scripts can have led to another page of the site by now.
                            current_url = await _read_browser_location(backend, session)
                            policy.check_url(current_url, allow_private_host=allow_private)
                            if source_authentication_redirect(request.url, current_url):
                                return auth_failure()
                        if (isinstance(links, dict) and not str(links.get("text") or "").strip()
                                and not (request.selector or request.ready_selector or request.ready_text)):
                            links = await shown_pdf_document(
                                backend, session, current_url, _text_room(request)) or links
                    atomic_text = isinstance(links, dict) and isinstance(links.get("text"), str)
                    if guarded and (not atomic_text or links.get("readiness_matched") is not True
                                    or links.get("url") != current_url):
                        return {"status": "failed", "failure_scope": "invocation", "requested_url": request.url, "page_url": current_url,
                            "read_kind": "text", "failure_reason": "source_context_unverified"}
                    if atomic_text:
                        text = links.pop("text")
                        links.pop("readiness_matched", None)
                        readiness_verified_in_capture = guarded
                    else:
                        text = ("" if isinstance(links, dict) and (links.get("link_coverage") or {}).get("scope_found") is False
                            else await backend.extract_text(session, request.selector))
                    room = _text_room(request)
                    data = {"selector": request.selector, "text": text[:room], "text_length": len(text),
                        "truncated": len(text) > room,
                        **({"atomic_text_capture": True, "captured_at": time.time()}
                           if atomic_text and links.get("url") else {})}
                    if (data["truncated"] and request.research_query and atomic_text
                            and links.get("url") == current_url
                            and focus_public_text):
                        from .browser_research import captured_text_window

                        data.update(await asyncio.to_thread(
                            captured_text_window, text, room, request.research_query))
                    boxes = getattr(backend, "embedded_text", None)
                    if boxes and atomic_text and links.get("url") == current_url and not (request.selector or engine_of(request)):
                        # After the page's own text and its limit, so that a long page cannot push it out.
                        inside, missing = await boxes(session)
                        data.update(text=data["text"] + inside, text_length=data["text_length"] + len(inside) + missing,
                                    truncated=data["truncated"] or missing > 0)
                    if isinstance(links, dict):
                        references = links.get("reference_markup") if links.pop("has_tables", False) else None
                        parse_page_references(links)
                        if atomic_text:
                            if extract_listing is None:
                                _parse_captured_listings(links, current_url)
                            else:
                                listing_snapshot = (links.pop("listing_markup", ()), links.pop("listing_base_url", current_url))
                            data.update(await _structured_page_evidence(links, current_url))
                        else:
                            links.pop("metadata_markup", None)
                            links.pop("open_graph_markup", None)
                            links.pop("publication_claims", None)
                            links.pop("listing_markup", None)
                            links.pop("listing_markup_truncated", None)
                            links.pop("listing_base_url", None)
                        if atomic_text and links.get("url") == current_url and references:
                            data.update(await asyncio.to_thread(_captured_table, references))
                        auto_detail = links.pop("auto_detail", True)
                        data.update(links)
                        if candidate_capture and atomic_text and links.get("url") == current_url:
                            data["listing_candidate_capture"] = True
                        if auto_detail and not detail_failure and not guarded and (heading := links.get("primary_heading")):
                            detail = None
                            detail_started = time.monotonic()
                            try:
                                # The page text is already captured. On a large page this optional
                                # look for product details can run for many seconds and find nothing.
                                # Finish before the batch does, or the captured text is lost with it.
                                async with asyncio.timeout(max(0, min(
                                        OPTIONAL_DETAIL_SECONDS, batch_deadline - time.monotonic() - 1))):
                                    detail = await backend.run_js(session, _browser_extract_detail_script(
                                        selector=request.selector, expected_heading=heading))
                            except Exception:
                                pass  # The original text read is already captured.
                            timing['detail_ms'] = round((time.monotonic() - detail_started) * 1000)
                            if isinstance(detail, dict) and detail.get("ok") and detail.get("page", {}).get("url") == links.get("url"):
                                record = detail.get("record", {})
                                data["observed_title"] = record.get("title")
                                data["observed_text"] = detail.get("observed_text")
                                if record.get("price"):
                                    data["observed_price"] = record["price"]
                    if detail_failure:
                        data["detail_extraction"] = detail_failure
                if listing_attempted and request.read_kind != "listing":
                    data["listing_snapshot_status"] = "unverified"
                    if data.get("atomic_text_capture") is True and data.get("url") == current_url:
                        if isinstance(capture, dict) and capture.get("url") == current_url:
                            links = data["links"]
                            anchors_by_url = {}
                            for row in links:
                                anchors_by_url.setdefault(row["url"], row)
                            for heading in capture.get("links", ()):
                                if anchor := anchors_by_url.get(heading["url"]):
                                    anchor["listing_heading"] = heading["text"]
                                else:
                                    links.append({**heading, "listing_heading": heading["text"]})
                        data["listing_selection"] = {"limit": limit,
                            "requested_count": limit if requested_count else None,
                            "outcome_ids": request.listing_outcome_ids}
                if request.read_kind == "text":
                    from nullion.source_context_projection import empty_atomic_text_capture

                    if engine_of(request) and isinstance(data.get("links"), list):
                        # A link that carries its target opens it without another visit to the engine.
                        data["links"] = [{**link, "url": target} for link in data["links"]
                                         if (target := carried_result_url(link["url"]))]
                    if (engine_of(request) and getattr(backend, "http_status", lambda _: None)(session) == 202
                            and all(same_publisher(request.url, link["url"]) for link in data.get("links") or ())):
                        # The engine took the search without any result, as with a check of its own.
                        return {"status": "failed", "failure_scope": "source", "requested_url": request.url, "page_url": current_url,
                            "read_kind": "text", "failure_reason": "source_error", "status_code": 202}

                    scope_missing = (data.get("link_coverage") or {}).get("scope_found") is False
                    empty_page = (
                        request.url
                        and not (request.selector or request.ready_selector or request.ready_text)
                        and empty_atomic_text_capture(data)
                    )
                    # Nothing but a sign-in form, at an address that stayed the same.
                    if (empty_page and flow_context.get("_own_page_read") is True
                            and await backend.run_js(session, _PASSWORD_FIELD_SHOWN)):
                        return auth_failure()
                    if (scope_missing or empty_page
                            or (data.get("detail_extraction") and not str(data.get("text") or "").strip())):
                        return {"status": "failed", "failure_scope": "invocation", "requested_url": request.url, "page_url": current_url,
                            "read_kind": "text", "failure_reason": "source_scope_missing" if scope_missing else "source_empty"}
                    # An engine's link to a result that stays on the engine shows a check of its own. That is no source.
                    # Neither is a results page without its results, so the next engine is asked.
                    if (request.url and data.get("url") == request.url and not data.get("links")
                            and len(str(data.get("text") or "")) < ENGINE_CHECK_CHARS and search_link_engine(request.url)
                            or engine_of(request) and results_missing(data)):
                        return {"status": "failed", "failure_scope": "invocation", "requested_url": request.url, "page_url": current_url,
                            "read_kind": "text", "failure_reason": "search_check"}
                observed_url = data.get("url") or await backend.run_js(session, "() => location.href")
                policy.check_url(observed_url,
                    allow_private_host=allow_private)
                if source_authentication_redirect(requested_destination, observed_url):
                    return auth_failure()
                if sent_to_service_address(requested_destination, observed_url):
                    # Without the address it ended on: that one belongs to this visit, not to the page.
                    return {"status": "failed", "requested_url": request.url, "read_kind": request.read_kind,
                            "failure_reason": "source_error", "failure_scope": "source",
                            "error": "The site did not show this page. It sent the visit to an address meant for programs, such as a check."}
                if request.read_kind != "listing":
                    completed_reads.add(PAGE_READ_TOOLS[request.read_kind])
                result = {"status": "completed", "requested_url": request.url, "page_url": observed_url,
                    "capture_id": uuid4().hex, "read_kind": request.read_kind,
                    "captured_at": data.get("captured_at", time.time()),
                    "readiness": {"selector": request.ready_selector,
                        "text": request.ready_text,
                        "condition_verified": bool(request.ready_selector or request.ready_text
                                                   or (request.read_kind == "detail" and request.expected_heading)),
                        **({"verified_in_capture": True} if readiness_verified_in_capture else {}),
                        **({"heading": request.expected_heading} if request.read_kind == "detail"
                           and request.expected_heading else {})},
                    "data": data}
                if request.read_kind == "listing":
                    result["atomic_listing_capture"] = True
                # Asked for only by own_page_read. A signed-out page can keep its address and show the sign-in form there.
                if flow_context.get("_own_page_read") is True and await backend.run_js(session, _PASSWORD_FIELD_SHOWN):
                    result["password_field_shown"] = True
                if followed_link:
                    result["followed_link"] = followed_link
                if listing_schema_status:
                    result["listing_schema_status"] = listing_schema_status
                if detail_schema_status:
                    result["detail_schema_status"] = detail_schema_status
                if request.verify_records:
                    from nullion.browser_verified_records import verified_page_capture
                    result["verified_page"] = verified_page_capture(page_url=observed_url, capture_time=time.time(),
                        context=data.pop("verified_context"), rows=data.pop("verified_records"),
                        fields=request.verify_records.fields)
                captured_listing_context = {
                    position: text for position, link in enumerate(data.get("links") or ())
                    if isinstance(link, dict) and (text := link.pop("listing_candidate_text", None))
                }
                # An already captured result survives a stalled cleanup or a
                # different page running out of time.
                verified_reads[index] = result
                if coverage_need and covered_at is None and data.get('table_text'):
                    from nullion.research_evidence_nodes import dated_record_links

                    # Discovery makes this same decision from the finished batch.
                    records, _ = await asyncio.to_thread(dated_record_links, data, coverage_need['windows'])
                    if covered_at is None and len(records) >= coverage_need['records']:
                        covered_at = time.monotonic()
                if ((saved_schema := request.item_schema or learned_schema) is not None and owns_tab
                        and not (followed_link or request.virtual_scroll)):
                    await asyncio.to_thread(remember_listing_layout, principal_id, current_url,
                        request.selector, saved_schema, data, request.max_items)
                if learned_detail_schema is not None and owns_tab and not followed_link:
                    await asyncio.to_thread(remember_detail_layout, principal_id, current_url,
                        request.selector, learned_detail_schema, data)
                if extract_listing is not None and data.get('atomic_text_capture') is True:
                    try:
                        if batch_deadline - time.monotonic() >= LISTING_EXTRACTION_BUDGET_SECONDS:
                            await extract_listing(session, data, LISTING_EXTRACTION_BUDGET_SECONDS,
                                                  captured_listing_context)
                    finally:
                        extraction = data.get('listing_extraction') or {}
                        matched = extraction.get('matched_links') or 0
                        if listing_snapshot is not None:
                            _parse_captured_listings(data, current_url, snapshot=listing_snapshot, augment=bool(matched))
                if (key and observed_url == key[0] and data.get("atomic_text_capture")
                        and data.get("text", "").strip()):
                    captures[key] = {k: v for k, v in result.items() if k != "data"}
                return result
            except Exception as error:
                return {"status": "failed", "requested_url": request.url, "read_kind": request.read_kind,
                    "error": str(error)[:500], **_browser_failure_output(error),
                    **({"followed_link": followed_link} if followed_link else {})}
            finally:
                timing['read_ms'] = round((time.monotonic() - read_started) * 1000)
                if owns_tab:
                    try:
                        await backend.close_session(session)
                    except Exception:
                        pass
                    else:
                        if forget_session is not None:
                            forget_session(session)
    async def read_page(index, page):
        result = await read(index, page)
        if result.get("status_code") in {202, 429} and (engine := engine_of(page)):
            refusing_engines.add(engine)
        if result.get("failure_reason") == "search_check" and (engine := search_link_engine(page.url)):
            refusing_engines.add(engine)
        return result

    async def read_leased(index, page):
        """One page's own fault never ends the others of its batch."""
        async with semaphore:
            try:
                return await read_page(index, page)
            except Exception:
                logger.debug('A public page read ended early', exc_info=True)
                return {"status": "failed", "requested_url": page.url, "read_kind": page.read_kind,
                        "failure_reason": "source_error", "failure_scope": "invocation"}

    # Several searches at once can make an engine refuse them all. Send one,
    # and the others after it answers or stays silent.
    first_searches = {}
    for index, page in enumerate(batch.pages):
        if index not in reused_pages and (engine := engine_of(page)):
            first_searches.setdefault(engine, (index, asyncio.Event()))

    async def read_in_turn(index, page):
        first, answered = first_searches.get(engine_of(page), (index, None))
        if first != index:
            with suppress(TimeoutError):
                await asyncio.wait_for(answered.wait(), FIRST_SEARCH_SECONDS)
        try:
            engine = search_link_engine(page.url) if page.url else None
            async with (site_slots[page_sites[index]] if page_sites else nullcontext(),
                        link_slots[engine] if engine else nullcontext()):
                return await (read_leased if use_public_dispatch else read_page)(index, page)
        finally:
            if first == index and answered is not None:
                answered.set()

    tasks = {index: asyncio.create_task(read_in_turn(index, page))
             for index, page in enumerate(batch.pages) if index not in reused_pages}
    beside = flow_context.get('_pages_beside_results') or ()
    awaited = [task for index, task in tasks.items() if batch.pages[index].url not in beside]
    cancelled = covered = False
    try:
        completed, pending = set(), set(tasks.values())
        while pending and time.monotonic() < batch_deadline:
            if is_cancelled():
                cancelled = True
                break
            # The covering list can turn out to be about something else, so the
            # answer always gets at least half of the pages to choose from.
            if beside and covered_at is None and completed.issuperset(awaited) and any(
                    task.result().get('status') == 'completed' for task in awaited):
                covered_at = time.monotonic()
            if (covered_at is not None and time.monotonic() - covered_at >= COVERED_BATCH_GRACE_SECONDS
                    and len(completed.intersection(awaited)) * 2 >= len(awaited)):
                covered = True
                break
            finished, pending = await asyncio.wait(pending, timeout=min(.1, max(0, batch_deadline-time.monotonic())),
                return_when=asyncio.FIRST_COMPLETED)
            completed.update(finished)
            if finished and on_progress is not None and not is_cancelled():
                observed = [task.result() for task in completed if not task.cancelled()]
                on_progress(completed=sum(r.get('status') == 'completed' for r in observed),
                    failed=sum(r.get('status') != 'completed' for r in observed),
                    records=sum(len(r.get('data', {}).get('items', ())) for r in observed if r.get('status') == 'completed'),
                    waiting=[index for index, task in tasks.items() if not task.done()])
        # Keep already observed pages if another source stalls. Cancellation
        # only closes the task-owned tabs, never the managed browser.
        for task in pending:
            task.cancel()
        results = dict(reused_pages)
        for index, task in tasks.items():
            request = batch.pages[index]
            results[index] = task.result() if task in completed and not task.cancelled() else verified_reads.get(index, {
                "status": "failed", "requested_url": request.url, "read_kind": request.read_kind,
                "failure_reason": "request_cancelled" if cancelled else "listing_covered" if covered else "source_timeout",
                "failure_scope": "invocation"})
            if diagnostic := layout_diagnostics.get(index):
                results[index]["layout_discovery"] = diagnostic
            if index in page_timings:
                results[index]["read_timing"] = page_timings[index]
        batch_result = ([results[index] for index in range(len(batch.pages))],
                        sorted(completed_reads), verified_link_sources)
        # Persist captured evidence before waiting on stalled tabs to close.
        if on_result is not None:
            on_result(batch_result)
        if pending:
            await asyncio.wait(pending, timeout=3)
        return batch_result
    finally:
        for task in tasks.values():
            if not task.done():
                task.cancel()


_PASSWORD_FIELD_SHOWN = """() => [...document.querySelectorAll('input[type="password"]')].some(
    field => field.getClientRects().length > 0 && getComputedStyle(field).visibility === 'visible')"""


def read_pages(owner, invocation):
    from nullion.plugins.browser_plugin.browser_tools import (
        _run, _ok, _fail, _principal_allows_private_host_navigation,
    )
    from nullion.tools import tool_execution_remaining_seconds, tool_execution_cancelled
    try:
        batch = _page_read_batch_for_invocation(invocation)
    except ValidationError as error:
        # The batch never reached navigation. Correct the invocation through
        # the shared repair contract without retiring the browser reader.
        issues = error.errors(include_input=False, include_context=False, include_url=False)
        return _fail(invocation, "Correct the page arguments using the registered schema.", {
            "reason": "invalid_tool_arguments", "executed": False, "validation": issues,
            "recovery": {"kind": "correct_arguments", "retry_tool_name": invocation.tool_name,
                         "argument_constraints": {"type": "object"},
                         "instruction": "Correct the reported fields and reuse completed reads."}})
    try:
        if len(batch.pages) > 1 and any(page.url is None for page in batch.pages):
            raise ValueError("Multiple reads require an explicit URL for every page")
        # Validate the entire batch before opening any tab. URLs and source text
        # are opaque references; no website or natural-language intent routing.
        for page in batch.pages:
            if page.listing_outcome_ids and (page.read_kind != "listing"
                    or len(set(page.listing_outcome_ids)) != len(page.listing_outcome_ids)
                    or any(not value or len(value) > 120 for value in page.listing_outcome_ids)):
                raise ValueError("Listing outcome IDs must be distinct existing outcomes of a listing read.")
            if page.read_kind == "listing" and (not page.url or page.follow_link_text or page.section_heading):
                raise ValueError("A listing needs its own explicit URL without a link or section traversal.")
            if page.expected_heading is not None and (page.read_kind != "detail" or not page.expected_heading.strip()):
                raise ValueError("Expected heading requires a detail read and a visible heading label.")
            if page.follow_link_text and not page.url:
                raise ValueError("Following an observed link requires an explicit source URL.")
            if page.retain_link_source and not page.follow_link_text:
                raise ValueError("Retaining a link source requires follow_link_text.")
            if page.verify_records and (page.read_kind != "items" or not page.selector
                    or not (page.ready_selector or page.ready_text)):
                raise ValueError("Record verification requires an item read, results selector and readiness condition.")
            for verification in (page.verify_records, page.retain_link_source):
                if verification is not None and ("title" not in verification.fields
                        or any(not 0 < len(value.strip()) <= 500 for value in verification.fields.values())):
                    raise ValueError("Record verification requires valid visible field selectors including title.")
            if page.url:
                owner._policy.check_url(page.url,
                    allow_private_host=_principal_allows_private_host_navigation(invocation.principal_id))
    except Exception as error:
        return _fail(invocation, str(error), {"reason": "invalid_tool_arguments"})
    parent_session = owner._session_id(invocation)
    reuse = invocation.read_batch_reuse
    if reuse is not None and reuse.scope_id != parent_session:
        return _fail(invocation, "The selected browser session changed. Read the pages in the current session.",
                     {"reason": "source_context_unverified", "executed": False})
    reused_pages = reuse.items if reuse is not None else {}
    owner._remember_session(invocation, parent_session, active=any(page.url is None for page in batch.pages))
    started = time.monotonic()
    allow_private = _principal_allows_private_host_navigation(invocation.principal_id)
    flow_context = invocation.flow_context or {}
    public_read = ((flow_context.get('_public_research_page_read') is True or any(page.layout_goal for page in batch.pages))
                   and not flow_context.get('browser_session_id')
                   and batch.session_id in {None, 'default'} and all(page.url for page in batch.pages)
                   and len(reused_pages) < len(batch.pages))
    used_public_worker = False
    parallel_limit = _page_parallelism(batch, public_read and flow_context.get('_public_research_page_read') is True,
                                       flow_context.get('_search_result_sites'))

    def register_session(session):
        with owner._cleanup_lock:
            owner._sessions_by_scope.setdefault(owner._cleanup_scope(invocation), set()).add(session)

    from nullion.request_progress import current_sources, publish_current_sources, publish_source_progress

    def reading(waiting):
        return current_sources(batch.pages[index].url for index in waiting if index < len(batch.pages))

    def progress(*, waiting=(), **counts):
        publish_source_progress(invocation, unit='pages', total=len(batch.pages) - len(reused_pages),
                                current=reading(waiting), **counts)

    publish_current_sources(invocation, reading([index for index in range(len(batch.pages)) if index not in reused_pages]))

    use_layout_model = public_read and any(index not in reused_pages and page.layout_goal
                                          for index, page in enumerate(batch.pages))
    use_listing_model = (public_read and not use_layout_model and flow_context.get('_browser_listing_extraction') is True
                         and any(index not in reused_pages and page.read_kind == 'text'
                                 and not (page.selector or page.follow_link_text)
                                 for index, page in enumerate(batch.pages)))

    async def execute():
        nonlocal used_public_worker
        remaining = tool_execution_remaining_seconds()
        budget = PAGE_READ_BUDGET_SECONDS + (LISTING_EXTRACTION_BUDGET_SECONDS if use_listing_model or use_layout_model else 0)
        if remaining is not None:
            budget = min(budget, max(0.0, remaining - 5 - (BROWSER_CONNECT_SECONDS if public_read else 0)))
        args = dict(parent_session=parent_session, invocation_id=invocation.invocation_id,
                    reused_pages=reused_pages, budget=budget, allow_private=allow_private,
                    focus_public_text=public_read and flow_context.get('_public_research_page_read') is True,
                    flow_context={key: flow_context[key] for key in ('_listing_candidate_capture', '_own_page_read', '_native_preflight_readiness',
                                                                   '_public_research_page_read', '_browser_listing_extraction',
                                                                   '_search_result_sites', '_listing_coverage_need', '_pages_beside_results')
                                  if key in flow_context})
        if (flow_context.get("_supplied_page_content") and _snapshot_context(flow_context)
                and not flow_context.get("browser_session_id") and batch.session_id in {None, "default"}):
            args["flow_context"]["_supplied_page_content"] = True
        if (flow_context.get("_linked_read_urls") and not public_read and _snapshot_context(flow_context)
                and not flow_context.get("browser_session_id") and not flow_context.get("_public_research_page_read")
                and (batch.session_id in {None, "default"} or batch.session_id in owner._issued_sessions(invocation))):
            args["flow_context"]["_linked_read_urls"] = flow_context["_linked_read_urls"]
        if public_read and not _snapshot_context(flow_context):
            args["share_snapshots"] = False
        if public_read:
            from .backends.session_recovery import BrowserRecoveryRequired
            from .public_page_reads import run_page_read_worker, unavailable_batch

            connecting = time.monotonic()
            try:
                connection = await asyncio.wait_for(owner._backend.browser_task_connection(parent_session),
                    BROWSER_CONNECT_SECONDS)
            except BrowserRecoveryRequired as error:
                return unavailable_batch(batch, reused_pages, **error.recovery_output())
            except Exception:
                return unavailable_batch(batch, reused_pages, 'browser_read_connection_unavailable')
            if connection is None:
                return unavailable_batch(batch, reused_pages, 'configured_browser_cdp_unavailable')
            endpoint, shared = connection
            if endpoint:
                getter = getattr(owner, '_model_client_getter', None)
                listing_model = getter() if getter is not None and (use_listing_model or use_layout_model) else None
                used_public_worker = True
                # The pages keep their own time when the browser was slow to start.
                args['budget'] = max(0., budget - (connecting - started))
                return await run_page_read_worker(endpoint, owner._policy, batch,
                    principal_id=invocation.principal_id, on_progress=progress, listing_model=listing_model, **args)
            if shared:
                return unavailable_batch(batch, reused_pages, 'configured_browser_cdp_unavailable')
            # This backend already owns its Playwright pages. Reuse it without
            # opening a second browser or treating a local session as failed CDP.
        return await execute_page_batch(owner._backend, owner._policy, batch, **args,
            principal_id=invocation.principal_id, is_cancelled=tool_execution_cancelled,
            on_progress=progress if invocation.progress_callback else None,
            register_session=register_session, forget_session=owner._forget_session)

    timeout = PAGE_READ_TIMEOUT_SECONDS + (BROWSER_CONNECT_SECONDS if public_read else 0) + (LISTING_EXTRACTION_BUDGET_SECONDS if use_listing_model or use_layout_model else 0)
    results, completed_reads, verified_link_sources = _run(execute(), timeout_seconds=timeout)
    items, details, documents, pages = [], [], [], []
    verified_pages = list(verified_link_sources)
    owned_constraints = {}
    page_timings = {}
    for index, (request, result) in enumerate(zip(batch.pages, results, strict=True)):
        if verified := result.pop("verified_page", None):
            verified_pages.append(verified)
        data = result.pop("data", {})
        if timing := result.pop("read_timing", None):
            page_timings[str(index)] = timing
        pages.append(result)
        constraints = request.model_dump(exclude={"url", "read_kind"}, exclude_defaults=True, exclude_none=True)
        if constraints:
            owned_constraints[str(index)] = constraints
        if result["status"] != "completed":
            if constraints:
                result["read_constraints"] = constraints
            continue
        page_url = result["page_url"]
        owner._read_first_policy.remember(invocation, result.get("requested_url"), page_url)
        if result.get("shared_capture"):
            continue
        # Native reads carry this across worker boundaries. Assign it here for
        # earlier workers before the page and its rows go into separate arrays.
        if "capture_id" not in result:
            result["capture_id"] = uuid4().hex
        capture_id = result["capture_id"]
        if result["read_kind"] == "items":
            result["coverage"] = data.get("coverage")
            result["item_count"] = len(data["items"])
            if data.get("url") == page_url:
                result["atomic_item_capture"] = True
                if data.get("listing_candidate_capture") is True:
                    result["listing_candidate_capture"] = True
            for row in data["items"]:
                if isinstance(row, dict):
                    row_id = row.get("capture_row_id") or uuid4().hex
                    items.append({**row, "source_page_url": page_url, "capture_id": capture_id,
                                  "capture_row_id": f"{capture_id}/{row_id}"})
            if document := data.get("page_document") or data.get("event_document") or data.get("article_document"):
                documents.append({**document, "capture_id": capture_id, "captured_at": result["captured_at"]})
        elif result["read_kind"] == "detail":
            record = data.get("record") or {}
            # Preserve the selector even when the library returns the
            # selected card as the root of its own extracted fragment.
            details.append({**data, "source_page_url": page_url, "capture_id": capture_id,
                            **({"selector": request.selector} if request.selector else {}), **{
                key: record[key] for key in ("title", "price", "availability", "description", "details") if key in record
            }})
        else:
            if data.get("reused_from"):
                data.pop("research_link_order", None)
                data.pop("research_passage_offsets", None)
            if request.research_query and data.get("atomic_text_capture") is True:
                from .browser_research import rank_captured_document

                rank_captured_document(data, request.research_query)
            documents.append({**data, "url": page_url, "capture_id": capture_id, "captured_at": result["captured_at"]})
    declarations = []
    for key, records, identities in (("items", items, ["capture_row_id"]),
                                     ("details", details, ["capture_id"]), ("documents", documents, ["capture_id"])):
        if records:
            context_fields = ({'items':['title','price_text','numeric_snippets','date_time','venue','url'],
                'details':['title','price','availability','observed_text','description','details'],
                'documents':['observed_title','observed_price','observed_text','text','links','url']})[key]
            declarations.append({"path": [key], "identity_fields": identities, "cardinality": "many",
                'context_fields':context_fields,
                **({'context_widths':{'observed_text':2000}} if key in {'details', 'documents'} else {})})
    completed = sum(page["status"] == "completed" for page in pages)
    reused = len(reused_pages)
    read_phases = {page["browser_read_phase"] for page in pages if page.get("browser_read_phase")}
    from nullion.turn_performance import browser_read_performance

    performance = browser_read_performance(pages, documents)
    listing_extractions = [row['listing_extraction'] for row in documents
                           if 'listing_extraction' in row and not row.get('reused_from')]
    fresh_completed = sum(page["status"] == "completed" and not page.get("reused_from") for page in pages)
    if reused < len(pages):
        publish_source_progress(invocation, unit='pages', completed=fresh_completed,
            failed=len(pages)-reused-fresh_completed, total=len(pages)-reused, records=len(items))
    output = {"result_kind": "browser_page_collection", "pages": pages, "items": items,
        "details": details, "documents": documents, "source_record_collections": declarations,
        "completed_pages": completed, "requested_pages": len(pages), "session_id": parent_session,
        "parallel_limit": parallel_limit, "elapsed_seconds": round(time.monotonic()-started, 3),
        **({"browser_read_driver": "playwright"} if used_public_worker else {}),
        **({"browser_read_failure_phase": next(iter(read_phases))} if len(read_phases) == 1 else {}),
        **({"performance": performance} if performance else {}),
        **({"browser_listing_extractions": listing_extractions} if listing_extractions else {}),
        **({"reused_pages": reused} if reused else {}),
        **({"verified_pages": verified_pages} if verified_pages else {})}
    # A wholly failed reconnect offers the existing numbered recovery choices.
    # Partial batches keep their observed findings and per-page failures.
    choice = None
    if not fresh_completed:
        choice = next((page for page in pages if page.get("requires_user_choice") and not page.get("reused_from")), None)
    if not completed or choice:
        if (len(pages) == 1 and pages[0].get("page_url") == "about:blank"
                and pages[0].get("failure_reason") == "source_not_ready"):
            output.update(reason="source_not_ready", failure_reason="source_not_ready",
                recovery={"kind": "correct_arguments", "retry_tool_name": invocation.tool_name,
                          "precondition": {"kind": "loaded_page", "session_id": parent_session},
                          "argument_constraints": {"explicit_url_required_for_blank_session": True},
                          "instruction": pages[0]["error"]})
        elif choice:
            output.update({key: value for key, value in choice.items()
                           if key not in {"status", "requested_url", "read_kind", "error"}})
        elif pages and all(page.get('failure_reason') in {'source_error','source_timeout'} for page in pages):
            output['failure_reason'] = 'source_timeout' if all(page.get('failure_reason')=='source_timeout' for page in pages) else 'source_error'
        failed = _fail(invocation, (output.get("recovery") or {}).get("instruction")
                       or "The requested pages could not be read", output)
        if page_timings:
            failed.response_requirements = {**(failed.response_requirements or {}), "_native_page_timings": page_timings}
        owner._read_first_policy.remember_result(invocation, failed)
        return failed
    result = _ok(invocation, output)
    result.response_requirements = {"_native_completed_reads": {
        "tool_names": sorted(completed_reads), "read_only": True},
        **({"_native_reused_observation": {"same_request": True, "external_read_executed": False}}
           if reused == len(pages) else {}),
        **({"_native_page_read_constraints": owned_constraints} if owned_constraints else {}),
        **({"_native_page_timings": page_timings} if page_timings else {})}
    owner._read_first_policy.remember_result(invocation, result)
    return result
