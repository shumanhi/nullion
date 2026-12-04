"""Read-only page batches in the configured browser, without an inner model loop."""
from __future__ import annotations

import asyncio
import hashlib
import json
import time
from dataclasses import replace
from string import Template
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, StrictBool


def rendered_control_rows_script(selector, row_selector):
    """Capture row labels and their associated controls in one native read."""
    args = json.dumps({"selector": selector or "body", "rowSelector": row_selector})
    return """() => {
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
        let complete = matchingRows.length <= 25;
        const rows = matchingRows.slice(0, 25).map(row => {
            const controls = Array.from(row.querySelectorAll(controlSelector))
                .filter(control => visible(control) || Array.from(control.labels || []).some(visible));
            const rowText = text(row);
            if (rowText.length > 800 || controls.length > 8) complete = false;
            return {text: rowText.slice(0, 800), controls: controls.slice(0, 8).map(control => {
                const label = (control.getAttribute('aria-label') || Array.from(control.labels || [])
                    .filter(visible).map(text).join(' ') || text(control) || control.getAttribute('title') || '').trim();
                if (label.length > 150) complete = false;
                return {
                    kind: control.getAttribute('role') || control.type || control.localName,
                    label: label.slice(0, 150),
                    enabled: !control.matches(':disabled') && !control.closest('[aria-disabled="true"],[inert]'),
                    selected: control.checked === true || control.getAttribute('aria-checked') === 'true'
                };
            })};
        });
        return {text: root.innerText, url: location.href, rows, row_coverage: {complete, visible_rows: matchingRows.length}};
    }""".replace('OPTIONS', args)


def text_links_script(selector=None, *, capture_text=False, include_links=True, capture_sections=False,
                      ready_selector=None, ready_text=None, listing_candidates=False):
    return """() => {
        const {selector, captureText, includeLinks, captureSections, readySelector, readyText, listingCandidates} = OPTIONS;
        const root = selector ? document.querySelector(selector) : document.body;
        if (!root) return {document_title:document.title, links:[], headings:[], link_coverage:{scope_found:false}};
        const captured = {url:location.href};
        if (readySelector || readyText) {
            captured.readiness_matched = readySelector
                ? [...document.querySelectorAll(readySelector)].some(node => node.getClientRects().length &&
                    getComputedStyle(node).visibility !== 'hidden')
                : (document.body?.innerText || '').toLowerCase().includes(readyText.toLowerCase());
        }
        if (captureText) captured.text = root.innerText;
        const headings = [...(root.matches('h1,h2,h3') ? [root] : []), ...root.querySelectorAll('h1,h2,h3')]
            .filter(node => node.getClientRects().length && getComputedStyle(node).visibility !== 'hidden');
        captured.document_title = document.title;
        captured.headings = headings.slice(0,24).map(node => ({level:Number(node.tagName.slice(1)),text:(node.innerText || '').trim().slice(0,1000)}));
        captured.heading_coverage = {scope_found:true,observed_count:headings.length,returned_count:Math.min(24,headings.length),truncated:headings.length>24};
        if (!includeLinks) return captured;
        const anchors = [...(root.matches('a[href]') ? [root] : []), ...root.querySelectorAll('a[href]')]
            .filter(node => node.getClientRects().length && getComputedStyle(node).visibility !== 'hidden'
                && ['http:', 'https:'].includes(node.protocol));
        const normalize = value => ' ' + value.normalize('NFKC').toLowerCase()
            .replace(/[^\\p{L}\\p{M}\\p{N}]+/gu, ' ').trim() + ' ';
        const title = normalize(document.title);
        const matchingHeadings = headings.filter(node => node.matches('h1')).map(node => node.innerText.trim())
            .filter(label => label.length <= 500 && normalize(label).trim().length >= 24 && title.includes(normalize(label)));
        const sectionGroups = new Map();
        for (const heading of captureSections ? headings : []) {
            const article = heading.closest('article,[role="article"]');
            if (!heading.matches('h2,h3') || !article || !root.contains(article)) continue;
            const parent = heading.parentElement;
            if (!sectionGroups.has(parent)) sectionGroups.set(parent, []);
            sectionGroups.get(parent).push(heading);
        }
        const ranked = [...sectionGroups.values()].sort((left, right) => right.length - left.length);
        let section_records = [];
        if (ranked.length && ranked[0].length >= 3 && ranked[0].length > (ranked[1]?.length || 0)) {
            section_records = ranked[0].slice(0, 40).map(heading => {
                let detail = '';
                for (let sibling = heading.nextElementSibling; sibling; sibling = sibling.nextElementSibling) {
                    if (sibling.matches('h1,h2,h3,h4,h5,h6')) break;
                    if (!sibling.matches('p') || !sibling.getClientRects().length
                        || getComputedStyle(sibling).visibility === 'hidden') continue;
                    const firstLine = sibling.innerText.trim().split(String.fromCharCode(10))[0];
                    if (firstLine && firstLine.length <= 4096) detail = firstLine;
                    break;
                }
                const title = heading.innerText.trim();
                return {title:title.length <= 4096 ? title : '', detail};
            }).filter(row => row.title);
        }
        const eligible = new Set(listingCandidates ? anchors.filter(node =>
            (selector || node.closest('main,[role="main"],article,[role="article"]'))
            && !node.hasAttribute('download')
            && !node.closest('nav,aside,footer,[role="navigation"],[role="dialog"],[hidden],[inert],[aria-hidden="true" i]')
            && (!node.checkVisibility || node.checkVisibility({opacityProperty:true,visibilityProperty:true})))
            : []);
        const orderedAnchors = listingCandidates
            ? [...eligible, ...anchors.filter(node => !eligible.has(node))]
            : anchors;
        return {...captured,
            ...(section_records.length ? {section_records, section_coverage:{
                observed_count:ranked[0].length, returned_count:section_records.length,
                truncated:ranked[0].length !== section_records.length || (ranked[1]?.length || 0) >= 3
            }} : {}),
            primary_heading:matchingHeadings.length === 1 ? matchingHeadings[0] : null,
            links:orderedAnchors.slice(0,200).map(node => ({
                text:(node.innerText || node.getAttribute('aria-label') || '').trim().slice(0,500), url:node.href,
                ...(eligible.has(node) ? {listing_candidate:true} : {}),
                ...(node.closest('h1,h2,h3,[role="heading"]') || node.querySelector('h1,h2,h3,[role="heading"]')
                    ? {heading_link:true} : {})})),
            link_coverage:{scope_found:true, observed_count:anchors.length, returned_count:Math.min(200,anchors.length), truncated:anchors.length>200}};
    }""".replace('OPTIONS', json.dumps(dict(selector=selector, captureText=capture_text, includeLinks=include_links, captureSections=capture_sections,
                                           readySelector=ready_selector, readyText=ready_text, listingCandidates=listing_candidates)))


def listing_snapshot_script(selector: str | None, limit: int) -> str:
    """Extract the page's visible linked content headings in publisher order."""
    return Template(r"""() => {
        const {selector, limit} = $options;
        const root = selector ? document.querySelector(selector) :
            document.querySelector('main,[role="main"]') || document.body;
        if (!root) return null;
        const visible = node => !node.closest('[hidden],[inert],[aria-hidden="true" i]')
            && (node.checkVisibility
                ? node.checkVisibility({opacityProperty: true, visibilityProperty: true})
                : node.getClientRects().length && getComputedStyle(node).visibility === 'visible');
        const headings = root.querySelectorAll('h1,h2,h3,h4,h5,h6,[role="heading"]');
        const page = new URL(location.href);
        page.hash = '';
        const articles = new Map();
        const groups = new Map();
        const leads = new Map();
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
            const destination = new URL(url);
            destination.hash = '';
            const group = heading.closest('li,[role="listitem"]')?.parentElement ||
                heading.closest('a[href]')?.parentElement || heading.parentElement;
            if (group && root.contains(group)) {
                if (!groups.has(group)) groups.set(group, new Map());
                const rows = groups.get(group);
                if (!rows.has(destination.href)) rows.set(destination.href, {text: title, url, heading_link: true});
            }
            if (article && root.contains(article)) {
                if (!articles.has(destination.href)) articles.set(destination.href, {text: title, url, heading_link: true});
            } else if (!articles.size && root !== document.body && heading.matches('h1,[role="heading"][aria-level="1"]')
                    && anchors.length === 1 && [...anchors[0].querySelectorAll('time[datetime]')]
                        .some(time => /^\d{4}-\d{2}-\d{2}(?:[Tt ]|$$)/.test(time.dateTime)
                            && Number.isFinite(Date.parse(time.dateTime)) && visible(time))) {
                // A linked, dated lead story can precede the article cards.
                leads.set(destination.href, {text: title, url, heading_link: true});
            }
        }
        const articleList = articles.size >= 2 && leads.size === 1
            ? new Map([...leads, ...articles]) : articles;
        const needed = Math.max(2, limit);
        const best = articleList.size >= needed ? articleList : [...groups.values()].reduce(
            (largest, group) => group.size > largest.size ? group : largest, articleList);
        return {url: location.href, links: [...best.values()].slice(0, limit), observed_count: best.size};
    }""").substitute(options=json.dumps({"selector": selector, "limit": limit}))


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
    from nullion.plugins.browser_plugin.browser_tools import _PRIVATE_CONTROL_SELECTOR

    plan = verification.model_dump()
    if not check_context:
        plan["context"] = []
    plan = json.dumps({**plan, "scope_selector": selector, "baseline": not check_context})
    return Template(r"""() => {
        const plan = $plan;
        const visible = node => node.checkVisibility
            ? node.checkVisibility({opacityProperty: true, visibilityProperty: true})
            : node.getClientRects().length && getComputedStyle(node).visibility === 'visible';
        const normalize = value => String(value || '').replace(/\s+/g, ' ').trim();
        const dateTypes = new Set(['date', 'datetime-local', 'month', 'time', 'week']);
        const valueAt = (root, selector, limit, context = false) => {
            const matches = [...root.querySelectorAll(selector)].filter(visible);
            if (matches.length !== 1) return '';
            const element = matches[0];
            let displayed = '';
            if (element.matches($private_controls) || element.isContentEditable
                    || element.tagName === 'TEXTAREA') return '';
            if (element.tagName === 'INPUT') {
                if (!context || !dateTypes.has(element.type)) return '';
                displayed = element.value;
            } else if (element.tagName === 'SELECT') {
                if (!context || element.multiple || element.size > 1) return '';
                displayed = element.selectedOptions[0]?.label;
            } else {
                displayed = element.innerText;
            }
            const value = normalize(displayed);
            return value.length <= limit ? value : '';
        };
        const context = [];
        for (const check of plan.context) {
            const value = valueAt(document, check.selector, 140, true);
            if (!value || value !== normalize(check.text)) return {verified_context: null};
            context.push(value);
        }
        const rows = new Set();
        const rowLimit = plan.baseline ? 31 : 30;
        for (const scope of document.querySelectorAll(plan.scope_selector)) {
            if (!visible(scope)) continue;
            for (const row of scope.querySelectorAll(plan.row_selector)) {
                if (visible(row)) rows.add(row);
                if (rows.size >= rowLimit) break;
            }
            if (rows.size >= rowLimit) break;
        }
        const limits = {title: 180, price_text: 48, compact_text: 250};
        const records = [...rows].slice(0, 30).map(row => Object.fromEntries(
            Object.entries(plan.fields).map(([name, selector]) => [name, valueAt(row, selector, limits[name])])
        ));
        return {...$extraction, url:location.href, verified_context: context, verified_records: records,
                ...(plan.baseline ? {verified_records_truncated: rows.size > 30} : {})};
    }""").substitute(plan=plan, extraction="(" + extraction + ")",
        private_controls=json.dumps(_PRIVATE_CONTROL_SELECTOR))



class PageRead(BaseModel):
    model_config = ConfigDict(extra="forbid")
    url: str | None = Field(default=None, min_length=1)
    follow_link_text: str | None = Field(default=None, min_length=1, max_length=500,
        description="For read-only navigation from url, follow the unique visible HTTP link with this exact label. "
                    "Use only a link observed on the source page. Readiness and extraction apply to its destination.")
    retain_link_source: LinkSourceRecords | None = Field(default=None,
        description="Verify useful overview facts on the source page before following the link. "
                    "They remain available even if the destination cannot be read.")
    read_kind: Literal["items", "detail", "text", "listing"] = Field(default="items",
        description="Use listing only for one explicit URL when a short ordered snapshot of linked titles and URLs "
                    "is the entire requested deliverable. The runtime can deliver the rows directly. Use text, "
                    "items or detail for interpretation, filters, completeness, summaries or destination checks.")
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
    max_text_chars: int = Field(default=16000, ge=1000, le=50000)
    verify_records: VerifyPageRecords | None = Field(default=None,
        description="Verify context and retain structured results for delivery if another source or the model times out.")


class PageReadBatch(BaseModel):
    model_config = ConfigDict(extra="forbid")
    pages: list[PageRead] = Field(min_length=1, max_length=6)
    independent_pages: StrictBool = False
    session_id: str | None = None


def page_read_batch_schema():
    """Expose the browser's mutually exclusive read shapes to tool callers."""
    schema = PageReadBatch.model_json_schema()
    pages = schema["properties"]["pages"]
    normal_kind = {"enum": ["items", "detail", "text"]}
    direct = {"properties": {"read_kind": normal_kind, "follow_link_text": {"type": "null"},
                             "retain_link_source": {"type": "null"}}}
    explicit_url = {"required": ["url"], "properties": {"url": {"type": "string", "minLength": 1}}}
    pages["anyOf"] = [
        {"title": "Read one page or the current tab", "maxItems": 1, "items": direct},
        {"title": "Read independent URLs", "minItems": 2, "items": {"allOf": [direct, explicit_url]}},
        {"title": "Follow one observed link", "maxItems": 1, "items": {
            "required": ["url", "follow_link_text"],
            "properties": {"url": explicit_url["properties"]["url"], "follow_link_text": {"type": "string"},
                           "read_kind": normal_kind},
        }},
        {"title": "Capture linked titles from one explicit listing URL", "maxItems": 1, "items": {
            "required": ["url", "read_kind"],
            "properties": {"url": explicit_url["properties"]["url"], "read_kind": {"const": "listing"},
                           "max_items": {"maximum": 12}, "follow_link_text": {"type": "null"},
                           "retain_link_source": {"type": "null"}, "section_heading": {"type": "null"}},
        }},
    ]
    return schema


def can_batch_read_plan(owner, arguments, principal_id):
    """Read-only preflight; invalid/blocked reads keep separate outcomes."""
    from nullion.plugins.browser_plugin.browser_tools import _principal_allows_private_host_navigation
    try:
        batch = PageReadBatch.model_validate(arguments)
        for page in batch.pages:
            if not page.url or page.follow_link_text:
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
                    self._read_results[key] = (now, deepcopy(result))
            while len(self._read_results) > 512:
                self._read_results.pop(next(iter(self._read_results)))

    def remember_result(self, invocation, result):
        urls = dict.fromkeys(url for page in result.output.get("pages", ())
                             for url in (page.get("requested_url"), page.get("page_url")))
        self._remember_read_result(invocation, urls, result, source_kind="read")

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
    if ".png" in extensions and context.get('source_artifact_delivery_requested') is True:
        return None  # Explicit visual evidence already requires visual capture.
    url = invocation.arguments["url"]
    adaptive = invocation.arguments.get('execution_kind') == 'adaptive_interaction'
    urls = list(dict.fromkeys([url, *(invocation.arguments.get("read_urls") or [])]))
    if len(urls) > 1 and (adaptive or invocation.arguments.get("independent_pages") is not True):
        return _fail(invocation, "Multiple source reads require an explicit independent read plan.",
            {"reason":"invalid_tool_arguments","executed":False})
    readiness = {name: invocation.arguments[name] for name in ("ready_text", "ready_selector")
                 if invocation.arguments.get(name)}
    interaction_reason = invocation.arguments.get('interaction_reason')
    if (adaptive and isinstance(interaction_reason, str) and interaction_reason.strip()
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
    pages = result.output.get("pages", ())
    if not result.output.get("requires_user_choice") and not any(
            page.get("failure_reason") == "request_cancelled" for page in pages):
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
    if (len(pages) == 1 and pages[0].get("status") == "completed"
            and not result.output.get("requires_user_choice") and not pages[0].get("requires_user_choice")):
        observed_url = pages[0].get("page_url")
        if isinstance(observed_url, str):
            continuation["native_step"] = {"tool_name": "browser_snapshot", "arguments": {"url": observed_url}}
    continuation["guidance"] = (
        "Only a text read ran. If the plan needs page controls, use native_step with known ready_text or "
        "ready_selector, then click the matching element_id. Resolve an invalid URL first. Choose relevant "
        "observed links and read their exact URLs with browser_read_pages before delegating a worker. "
        "Use clarify for quoted missing input. Use adaptive_interaction only when a necessary interaction "
        "cannot be done with native controls, and supply interaction_reason describing that observed need."
    )
    result.output.update(completion_scope="tool_step", strategy={
        "kind": "native_read_preflight", "adaptive_browser_started": False,
        "read_reused":reused, "source_invocation_id":source_invocation_id,
        "continuation": continuation,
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
            observed.update(_interaction_urls(output.get("results", ()), "url"))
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


def reusable_text_pages(owner, invocation, receipts):
    """Select compatible completed text captures from the current browser session."""
    from collections import Counter
    from copy import deepcopy
    from nullion.plugins.browser_plugin.browser_policy import _is_private_host
    from nullion.search_coverage import public_source_url
    from nullion.source_context_projection import empty_atomic_text_capture
    from nullion.tools import ReadBatchReuse

    context = invocation.flow_context or {}
    if any(context.get(key) for key in ("scheduled_task_run", "prepare_live_observation", "_listing_candidate_capture")):
        return None
    if context.get("flow_kind") == "live_tracker":
        return None
    try:
        batch = PageReadBatch.model_validate(invocation.arguments)
    except ValueError:
        return None
    if not batch.independent_pages and len(batch.pages) > 1:
        return None

    def allowed(url):
        parsed = public_source_url(url)
        return (parsed is not None and not _is_private_host(parsed.hostname)
                and owner._policy.is_allowed(url))

    snapshot_options = {"selector", "max_text_chars"}
    if any(page.read_kind != "text" or not allowed(page.url)
            or page.model_dump(exclude={"url", "read_kind"}, exclude_defaults=True, exclude_none=True).keys()
               - snapshot_options for page in batch.pages):
        return None

    session_id = owner._session_id(invocation)
    pages = {}
    seen = set()
    # Only native receipts from the same request and browser session reach here.
    for receipt in reversed(tuple(receipts)):
        output = receipt.output
        requirements = receipt.response_requirements or {}
        if (output.get("result_kind") not in {"browser_page_collection", "user_choice_required"}
                or output.get("session_id") != session_id
                or any(requirements.get(key) for key in ("_native_reused_observation", "_native_scheduled_source_artifact"))):
            continue
        attempts = []
        for page_index, captured in enumerate(output.get("pages", ())):
            constraints = (requirements.get("_native_page_read_constraints") or {}).get(
                str(page_index), captured.get("read_constraints", {}))
            if captured.get("read_kind") == "text" and not captured.get("reused_from"):
                identity = (captured.get("requested_url"), constraints.get("selector"))
                attempts.append((page_index, captured, constraints, identity))
        concurrent = Counter(identity for _, _, _, identity in attempts) if output.get("parallel_limit") == 2 else {}
        for page_index, captured, constraints, identity in reversed(attempts):
            if identity in seen:
                continue
            seen.add(identity)
            # Ordered rows are in attempt order. For concurrent duplicates,
            # there is no reliable ordering between a success and a failure.
            if (concurrent.get(identity, 0) > 1 or captured.get("status") != "completed" or captured.get("followed_link")
                    or (captured.get("readiness") or {}).get("condition_verified")
                    or constraints.keys() - snapshot_options
                    or not allowed(captured.get("page_url"))):
                continue
            document_matches = [(i, doc) for i, doc in enumerate(output.get("documents", ()))
                                if doc.get("url") == captured["page_url"]
                                and doc.get("captured_at") == captured.get("captured_at")]
            if len(document_matches) != 1:
                continue
            doc_index, document = document_matches[0]
            text, length = document.get("text"), document.get("text_length")
            if (not isinstance(text, str) or (not text.strip() and not empty_atomic_text_capture(document))
                    or type(length) is not int or length < len(text)
                    or document.get("truncated") is not (length > len(text))
                    or document.get("detail_extraction") or document.get("listing_snapshot_status")
                    or document.get("listing_candidate_capture")):
                continue
            for index, request in enumerate(batch.pages):
                if (index in pages or request.url != captured.get("requested_url")
                        or request.selector != document.get("selector")
                        or min(length, request.max_text_chars) > len(text)):
                    continue
                original = {"invocation_id": receipt.invocation_id, "page_index": page_index,
                            "document_index": doc_index}
                pages[index] = {**deepcopy(captured), "reused_from": original,
                    "data": {**deepcopy(document), "reused_from": original, "text": text[:request.max_text_chars],
                             "truncated": length > request.max_text_chars}}
        if len(pages) == len(batch.pages):
            break
    return ReadBatchReuse(session_id, pages) if pages else None


def read_pages(owner, invocation):
    from nullion.plugins.browser_plugin.browser_tools import (
        _run, _ok, _fail, _browser_failure_output, _browser_extract_items_script,
        _browser_extract_detail_script, _principal_allows_private_host_navigation,
    )
    from nullion.tools import tool_execution_remaining_seconds, tool_execution_cancelled
    try:
        batch = PageReadBatch.model_validate(invocation.arguments)
        if len(batch.pages) > 1 and any(page.url is None for page in batch.pages):
            raise ValueError("Multiple reads require an explicit URL for every page")
        # Validate the entire batch before opening any tab. URLs and source text
        # are opaque references; no website or natural-language intent routing.
        for page in batch.pages:
            if page.listing_outcome_ids and (page.read_kind != "listing"
                    or len(set(page.listing_outcome_ids)) != len(page.listing_outcome_ids)
                    or any(not value or len(value) > 120 for value in page.listing_outcome_ids)):
                raise ValueError("Listing outcome IDs must be distinct existing outcomes of a listing read.")
            if page.read_kind == "listing" and (len(batch.pages) != 1 or not page.url
                    or page.follow_link_text or page.section_heading
                    or ("max_items" in page.model_fields_set and page.max_items > 12)):
                raise ValueError("A listing snapshot requires one explicit page URL and up to 12 linked titles.")
            if page.expected_heading is not None and (page.read_kind != "detail" or not page.expected_heading.strip()):
                raise ValueError("Expected heading requires a detail read and a visible heading label.")
            if page.follow_link_text and (not page.url or len(batch.pages) != 1):
                raise ValueError("Following an observed link requires one source URL in a single-page read.")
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
    if reuse is not None and reuse.session_id != parent_session:
        return _fail(invocation, "The selected browser session changed. Read the pages in the current session.",
                     {"reason": "source_context_unverified", "executed": False})
    reused_pages = reuse.pages if reuse is not None else {}
    owner._remember_session(invocation, parent_session, active=any(page.url is None for page in batch.pages))
    started = time.monotonic()
    completed_reads = set()
    verified_link_sources = []
    parallel_limit = 2 if batch.independent_pages else 1

    async def execute():
        semaphore = asyncio.Semaphore(parallel_limit)
        verified_reads = {}

        async def read(index, request):
            # The current tab is retained when no URL is supplied. Explicit
            # page reads use task-owned tabs, leaving the user's current tab.
            session = parent_session if request.url is None else parent_session + "-read-" + hashlib.sha256(
                f"{invocation.invocation_id}:{index}".encode()).hexdigest()[:12]
            owns_tab = session != parent_session
            async with semaphore:
                followed_link = None
                try:
                    if owns_tab:
                        # Register the exact owned tab before creation. A
                        # cancelled/failed close remains eligible for the
                        # existing scope cleanup; no global tab sweep is used.
                        with owner._cleanup_lock:
                            owner._sessions_by_scope.setdefault(owner._cleanup_scope(invocation), set()).add(session)
                        inherit = getattr(owner._backend, "share_session_context", None)
                        if inherit is not None:
                            import inspect
                            pending_context = inherit(parent_session, session)
                            if inspect.isawaitable(pending_context):
                                await pending_context
                        await owner._backend.navigate(session, request.url)
                        completed_reads.add("browser_navigate")
                    if request.follow_link_text:
                        allow_private = _principal_allows_private_host_navigation(invocation.principal_id)
                        source_url = await owner._backend.run_js(session, "() => location.href")
                        owner._policy.check_url(source_url, allow_private_host=allow_private)
                        link_script = observed_link_script(request.follow_link_text)
                        link_deadline = time.monotonic() + 5
                        observation = await owner._backend.run_js(session, link_script)
                        while (isinstance(observation, dict) and observation.get("url") == source_url
                               and observation.get("links") == [] and time.monotonic() < link_deadline):
                            await asyncio.sleep(0.25)
                            observation = await owner._backend.run_js(session, link_script)
                        if not isinstance(observation, dict) or observation.get("url") != source_url:
                            return {"status": "failed", "requested_url": request.url, "page_url": source_url,
                                "read_kind": request.read_kind, "failure_reason": "source_context_unverified"}
                        links = observation.get("links")
                        if verification := request.retain_link_source:
                            from nullion.browser_verified_records import verified_page_capture

                            script = verified_items_script("{}", selector=verification.selector, verification=verification)
                            source = await owner._backend.run_js(session, script)
                            if isinstance(source, dict) and source.get("url") == source_url:
                                captured = verified_page_capture(page_url=source_url, capture_time=time.time(),
                                    context=source.get("verified_context"), rows=source.get("verified_records") or (),
                                    fields=verification.fields)
                                if captured:
                                    verified_link_sources.append(captured)
                        if not isinstance(links, list) or len(links) != 1:
                            return {"status": "failed", "requested_url": request.url, "page_url": source_url,
                                "read_kind": request.read_kind,
                                "failure_reason": "source_link_ambiguous" if links else "source_link_unavailable"}
                        destination = links[0]
                        owner._policy.check_url(destination, allow_private_host=allow_private)
                        followed_link = {"source_url": source_url, "destination_url": destination}
                        await owner._backend.navigate(session, destination)
                    readiness_verified_in_capture = False
                    if request.ready_selector:
                        await owner._backend.wait_for(session, request.ready_selector, None, None, 5)
                        completed_reads.add("browser_wait_for")
                    if request.ready_text:
                        await owner._backend.wait_for(session, None, None, request.ready_text, 5)
                        completed_reads.add("browser_wait_for")
                    current_url = await owner._backend.run_js(session, "() => location.href")
                    owner._policy.check_url(current_url,
                        allow_private_host=_principal_allows_private_host_navigation(invocation.principal_id))
                    listing_attempted = request.read_kind == "listing"
                    if listing_attempted:
                        requested_count = "max_items" in request.model_fields_set
                        limit = request.max_items if requested_count else 6
                        script = listing_snapshot_script(request.selector, limit)
                        minimum = max(2, limit if requested_count else 3)
                        deadline = time.monotonic() + 1.2
                        while True:
                            capture = await owner._backend.run_js(session, script)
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
                        candidate_capture = ((invocation.flow_context or {}).get("_listing_candidate_capture") is True
                            and len(batch.pages) == 1 and not (request.verify_records or request.follow_link_text
                                or request.selector or request.section_heading or request.ready_selector or request.ready_text))
                        script = _browser_extract_items_script(max_items=request.max_items,
                            selector=request.selector, section_heading=request.section_heading,
                            listing_candidates=candidate_capture)
                        if request.verify_records:
                            script = verified_items_script(script, selector=request.selector, verification=request.verify_records)
                        data = await owner._backend.run_js(session, script)
                        if request.verify_records and isinstance(data, dict) and data.get("verified_context") is None:
                            return {"status": "failed", "requested_url": request.url, "page_url": current_url,
                                    "read_kind": "items", "failure_reason": "source_context_unverified"}
                        if not isinstance(data, dict) or not isinstance(data.get("items"), list):
                            raise ValueError("Page item extraction returned an invalid result")
                        if (data.get("coverage") or {}).get("scope_found") is False:
                            return {"status": "failed", "page_url": current_url, "requested_url": request.url,
                                "failure_reason": "source_scope_missing", "coverage": data.get("coverage"),
                                "read_kind": request.read_kind}
                        if candidate_capture and data.get("url") == current_url:
                            data["listing_candidate_capture"] = True
                    elif request.read_kind == "detail":
                        script = _browser_extract_detail_script(selector=request.selector,
                            expected_heading=request.expected_heading, match_document_title=True)
                        heading_deadline = time.monotonic() + 5
                        data = await owner._backend.run_js(session, script)
                        while (request.expected_heading and isinstance(data, dict)
                               and data.get("reason") in {"expected_detail_heading_missing", "scope_not_found"}
                               and time.monotonic() < heading_deadline):
                            await asyncio.sleep(0.25)
                            data = await owner._backend.run_js(session, script)
                        if not isinstance(data, dict):
                            raise ValueError("Page detail extraction returned an invalid result")
                        if data.get("ok") is False:
                            if request.expected_heading:
                                return {"status": "failed", "requested_url": request.url, "page_url": current_url,
                                    "read_kind": "detail", "failure_reason": data.get("reason")}
                            # The same authorized DOM can still expose text. Keep
                            # this failure as provenance, not a completed detail.
                            detail_failure = {"ok": False, "reason": data.get("reason")}
                            links = await owner._backend.run_js(session, text_links_script(request.selector))
                            text = ("" if isinstance(links, dict) and (links.get("link_coverage") or {}).get("scope_found") is False
                                else await owner._backend.extract_text(session, request.selector))
                            data = {"selector": request.selector, "text": text[:request.max_text_chars],
                                "text_length": len(text), "truncated": len(text) > request.max_text_chars,
                                "detail_extraction": detail_failure}
                            if isinstance(links, dict):
                                data.update(links)
                            request = request.model_copy(update={"read_kind": "text"})
                    else:
                        guarded = bool((invocation.flow_context or {}).get("_native_preflight_readiness")
                                       and (request.ready_selector or request.ready_text))
                        candidate_capture = bool((invocation.flow_context or {}).get("_listing_candidate_capture"))
                        links = await owner._backend.run_js(session, text_links_script(request.selector, capture_text=True,
                            capture_sections=True,
                            ready_selector=request.ready_selector if guarded else None,
                            ready_text=request.ready_text if guarded else None,
                            listing_candidates=listing_attempted or candidate_capture))
                        atomic_text = isinstance(links, dict) and isinstance(links.get("text"), str)
                        if guarded and (not atomic_text or links.get("readiness_matched") is not True
                                        or links.get("url") != current_url):
                            return {"status": "failed", "requested_url": request.url, "page_url": current_url,
                                "read_kind": "text", "failure_reason": "source_context_unverified"}
                        if atomic_text:
                            text = links.pop("text")
                            links.pop("readiness_matched", None)
                            readiness_verified_in_capture = guarded
                        else:
                            text = ("" if isinstance(links, dict) and (links.get("link_coverage") or {}).get("scope_found") is False
                                else await owner._backend.extract_text(session, request.selector))
                        data = {"selector": request.selector, "text": text[:request.max_text_chars], "text_length": len(text),
                            "truncated": len(text) > request.max_text_chars,
                            **({"atomic_text_capture": True, "captured_at": time.time()}
                               if atomic_text and links.get("url") else {})}
                        if isinstance(links, dict):
                            data.update(links)
                            if candidate_capture and atomic_text and links.get("url") == current_url:
                                data["listing_candidate_capture"] = True
                            if not guarded and (heading := links.get("primary_heading")):
                                detail = None
                                try:
                                    detail = await owner._backend.run_js(session, _browser_extract_detail_script(
                                        selector=request.selector, expected_heading=heading))
                                except Exception:
                                    pass  # The original text read is already captured.
                                if isinstance(detail, dict) and detail.get("ok") and detail.get("page", {}).get("url") == links.get("url"):
                                    record = detail.get("record", {})
                                    data["observed_title"] = record.get("title")
                                    data["observed_text"] = detail.get("observed_text")
                                    if record.get("price"):
                                        data["observed_price"] = record["price"]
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
                    if sections := data.get("section_records"):
                        from nullion.redaction import redact_text

                        data["section_records"] = [
                            {"title": redact_text(row["title"])[:240],
                             "detail": redact_text(row["detail"])[:120]}
                            for row in sections
                        ]
                    if request.read_kind == "text" and (
                            (data.get("detail_extraction") and not str(data.get("text") or "").strip())
                            or (data.get("link_coverage") or {}).get("scope_found") is False):
                        return {"status": "failed", "requested_url": request.url, "page_url": current_url,
                            "read_kind": "text", "failure_reason": "source_scope_missing"
                                if (data.get("link_coverage") or {}).get("scope_found") is False else "source_empty"}
                    observed_url = data.get("url") or await owner._backend.run_js(session, "() => location.href")
                    owner._policy.check_url(observed_url,
                        allow_private_host=_principal_allows_private_host_navigation(invocation.principal_id))
                    if request.read_kind != "listing":
                        completed_reads.add({"items": "browser_extract_items", "detail": "browser_extract_detail",
                                             "text": "browser_extract_text"}[request.read_kind])
                    result = {"status": "completed", "requested_url": request.url, "page_url": observed_url,
                        "read_kind": request.read_kind, "captured_at": data.get("captured_at", time.time()),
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
                    if followed_link:
                        result["followed_link"] = followed_link
                    if request.verify_records:
                        from nullion.browser_verified_records import verified_page_capture
                        result["verified_page"] = verified_page_capture(page_url=observed_url, capture_time=time.time(),
                            context=data.pop("verified_context"), rows=data.pop("verified_records"),
                            fields=request.verify_records.fields)
                        if result["verified_page"]:
                            # Closing a task-owned tab must not revoke a page
                            # result already captured before the batch deadline.
                            verified_reads[index] = result
                    return result
                except Exception as error:
                    return {"status": "failed", "requested_url": request.url, "read_kind": request.read_kind,
                        "error": str(error)[:500], **_browser_failure_output(error),
                        **({"followed_link": followed_link} if followed_link else {})}
                finally:
                    if owns_tab:
                        try:
                            await owner._backend.close_session(session)
                        except Exception:
                            pass
                        else:
                            owner._forget_session(session)
        tasks = {index: asyncio.create_task(read(index, page)) for index, page in enumerate(batch.pages)
                 if index not in reused_pages}
        remaining = tool_execution_remaining_seconds()
        budget = min(35.0, max(0.0, remaining - 5)) if remaining is not None else 35.0
        cancelled = False
        try:
            completed, pending = set(), set(tasks.values())
            deadline = time.monotonic() + budget
            while pending and time.monotonic() < deadline:
                if tool_execution_cancelled():
                    cancelled = True
                    break
                finished, pending = await asyncio.wait(pending, timeout=min(.1, max(0, deadline-time.monotonic())),
                    return_when=asyncio.FIRST_COMPLETED)
                completed.update(finished)
                if finished and invocation.progress_callback is not None and not tool_execution_cancelled():
                    observed = [task.result() for task in completed if not task.cancelled()]
                    from nullion.request_progress import publish_source_progress
                    publish_source_progress(invocation, unit='pages', total=len(batch.pages),
                        completed=sum(r.get('status') == 'completed' for r in observed),
                        failed=sum(r.get('status') != 'completed' for r in observed),
                        records=sum(len(r.get('data', {}).get('items', ())) for r in observed if r.get('status') == 'completed'))
            # Keep already observed pages if another source stalls. Cancellation
            # only closes the task-owned tabs, never the managed browser.
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.wait(pending, timeout=3)
            results = dict(reused_pages)
            for index, task in tasks.items():
                request = batch.pages[index]
                results[index] = task.result() if task in completed and not task.cancelled() else verified_reads.get(index, {
                    "status": "failed", "requested_url": request.url, "read_kind": request.read_kind,
                    "failure_reason": "request_cancelled" if cancelled else "source_timeout", "failure_scope": "invocation"})
            return [results[index] for index in range(len(batch.pages))]
        finally:
            for task in tasks.values():
                if not task.done():
                    task.cancel()

    results = _run(execute(), timeout_seconds=45)
    items, details, documents, pages = [], [], [], []
    verified_pages = list(verified_link_sources)
    owned_constraints = {}
    for index, (request, result) in enumerate(zip(batch.pages, results, strict=True)):
        if verified := result.pop("verified_page", None):
            verified_pages.append(verified)
        data = result.pop("data", {})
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
        if result["read_kind"] == "items":
            result["coverage"] = data.get("coverage")
            result["item_count"] = len(data["items"])
            if data.get("url") == page_url:
                result["atomic_item_capture"] = True
                if data.get("listing_candidate_capture") is True:
                    result["listing_candidate_capture"] = True
            items.extend({**row, "source_page_url": page_url} for row in data["items"] if isinstance(row, dict))
        elif result["read_kind"] == "detail":
            record = data.get("record") or {}
            details.append({**data, "source_page_url": page_url, **{
                key: record[key] for key in ("title", "price", "availability", "description", "details") if key in record
            }})
        else:
            documents.append({**data, "url": page_url, "captured_at": result["captured_at"]})
    declarations = []
    for key, records, identities in (("items", items, ["source_page_url", "source_index"]),
                                     ("details", details, ["source_page_url"]), ("documents", documents, ["url"])):
        if records:
            context_fields = ({'items':['title','price_text','numeric_snippets','url'],
                'details':['title','price','availability','observed_text','description','details'],
                'documents':['observed_title','observed_price','observed_text','text','links','url']})[key]
            declarations.append({"path": [key], "identity_fields": identities, "cardinality": "many",
                'context_fields':context_fields,
                **({'context_widths':{'observed_text':2000}} if key in {'details', 'documents'} else {})})
    completed = sum(page["status"] == "completed" for page in pages)
    reused = len(reused_pages)
    from nullion.request_progress import publish_source_progress
    if reused < len(pages):
        publish_source_progress(invocation, unit='pages', completed=completed-reused,
            failed=len(pages)-completed, total=len(pages)-reused, records=len(items))
    output = {"result_kind": "browser_page_collection", "pages": pages, "items": items,
        "details": details, "documents": documents, "source_record_collections": declarations,
        "completed_pages": completed, "requested_pages": len(pages), "session_id": parent_session,
        "parallel_limit": parallel_limit, "elapsed_seconds": round(time.monotonic()-started, 3),
        **({"reused_pages": reused} if reused else {}),
        **({"verified_pages": verified_pages} if verified_pages else {})}
    # A wholly failed reconnect offers the existing numbered recovery choices.
    # Partial batches keep their observed findings and per-page failures.
    choice = None
    if completed == reused:
        choice = next((page for page in pages if page.get("requires_user_choice") and not page.get("reused_from")), None)
    if not completed or choice:
        if choice:
            output.update({key: value for key, value in choice.items()
                           if key not in {"status", "requested_url", "read_kind", "error"}})
        elif pages and all(page.get('failure_reason') in {'source_error','source_timeout'} for page in pages):
            output['failure_reason'] = 'source_timeout' if all(page.get('failure_reason')=='source_timeout' for page in pages) else 'source_error'
        failed = _fail(invocation, "The requested pages could not be read", output)
        owner._read_first_policy.remember_result(invocation, failed)
        return failed
    result = _ok(invocation, output)
    result.response_requirements = {"_native_completed_reads": {
        "tool_names": sorted(completed_reads), "read_only": True},
        **({"_native_reused_observation": {"same_request": True, "external_read_executed": False}}
           if reused == len(pages) else {}),
        **({"_native_page_read_constraints": owned_constraints} if owned_constraints else {})}
    owner._read_first_policy.remember_result(invocation, result)
    return result
