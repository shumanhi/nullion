"""Schema extraction from bounded, visible browser captures."""
from __future__ import annotations

import json
import os
from datetime import date
from functools import lru_cache
from string import Template
from typing import Annotated, Literal, get_args

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, ValidationError

from .browser_observation import SET_ASIDE

Selector = Annotated[str, StringConstraints(min_length=1, max_length=500)]
# Every DOM reader runs this in the same snapshot as the visible record.
# Never derive a date from the displayed wording or the current clock.
CAPTURE_TIMES = SET_ASIDE + r"""
const capturedTimes = (root, visible, {owners, anchor, page} = {}) => {
    const props = ['startDate','endDate','datePublished','dateCreated','dateModified','datePosted'];
    const selector = ['time[datetime]', ...props.map(key => '[itemprop~="'+key+'"][content]')].join(',');
    const boundary = 'article,li,tr,[role="article"],[role="listitem"],[itemscope]';
    if (anchor && !root.matches(boundary)) {
        // A heuristic text preview can enclose several separate linked records.
        let local = anchor;
        if (root === anchor && anchor.parentElement?.matches('div,p,section')) root = anchor.parentElement;
        while (local !== root && local.parentElement &&
               ![...local.parentElement.querySelectorAll('a[href]')].some(link => link !== anchor))
            local = local.parentElement;
        root = local;
    }
    const times = [];
    const input = document.createElement('input');
    for (const node of [root, ...root.querySelectorAll(selector)]) {
        if (!node.matches(selector) || !visible(node) || setAside(node)) continue;
        const owner = node.closest(boundary);
        if (owner && owner !== root && root.contains(owner)) continue;
        if (page && !owner && node !== root) {
            let parent = node.parentElement;
            while (parent !== root && !parent.matches('a[href]') && !parent.querySelector('a[href],h2,h3'))
                parent = parent.parentElement;
            if (parent !== root) continue;
        }
        if (owners && node !== root) {
            let parent = node;
            while (parent !== root && !owners.has(parent)) parent = parent.parentElement;
            if (parent !== root) continue;
        }
        const value = (node.getAttribute('datetime') || node.getAttribute('content') || '').trim();
        // Retain only machine dates or times, never arbitrary page attributes.
        const local = value.replace(/(?:[Zz]|[+-]\d\d:?\d\d)$/, '');
        input.type = local.includes(':') ? (local.includes('-') ? 'datetime-local' : 'time') : 'date';
        // HTML controls validate the civil date and clock without changing the source offset.
        input.value = local.replace('t', 'T').replace(/(\.\d{3})\d+$/, '$1');
        if (!input.value || (local !== value && !Number.isFinite(Date.parse(value)))) continue;
        const declared = (node.getAttribute('itemprop') || '').split(/\s+/);
        const property = props.find(key => declared.includes(key)) || 'datetime';
        times.push({property, value});
    }
    return times.length ? {timestamps: times} : {};
};
"""


def _take_timestamps(record):
    """Decode only the attribute written by the native snapshot, never page markup."""
    return json.loads(record.pop("captured_times", None) or "[]")


ItemField = Literal["title", "price_text", "compact_text", "url", "date_time", "venue"]
_LINK_FIELDS = ("url", "ticket_url")
_LISTING_LAYOUT_CACHE = "browser.listing_layout"
_DETAIL_LAYOUT_CACHE = "browser.detail_layout"


class RenderedItemSchema(BaseModel):
    model_config = ConfigDict(extra="forbid")

    row_selector: Selector = Field(description="Observed CSS selector for the repeated visible rows.")
    fields: dict[ItemField, Selector] = Field(
        min_length=1, description="Observed field selectors relative to each row. A URL selector must identify a link.",
    )


class DetailFields(BaseModel):
    model_config = ConfigDict(extra="forbid")

    title: Selector
    price: Selector | None = None
    availability: Selector | None = None
    date_time: Selector | None = None
    venue: Selector | None = None
    description: Selector | None = None
    ticket_url: Selector | None = None


class RenderedDetailSchema(BaseModel):
    model_config = ConfigDict(extra="forbid")

    row_selector: Selector = Field(description="Observed CSS selector for one visible detail record.")
    fields: DetailFields = Field(description="Observed selectors relative to the detail record.")


def _date_slot(value: str) -> str | None:
    try:
        if date.fromisoformat(value).isoformat() == value:
            return None
    except ValueError:
        pass
    return value


def _layout_key(principal_id, url, selector, *, namespace=_LISTING_LAYOUT_CACHE):
    from nullion.runtime_cache import cache_key
    from nullion.search_coverage import public_source_url
    from .browser_config import nullion_runtime_home

    if not principal_id or (source := public_source_url(url)) is None:
        return None
    checkpoint = os.environ.get("NULLION_CHECKPOINT_PATH") or str(nullion_runtime_home() / "runtime.db")
    if namespace == _DETAIL_LAYOUT_CACHE:
        return cache_key(namespace, (checkpoint, principal_id, source.geturl(), selector))
    # Preserve the route shape and every non-date parameter. A date may be a
    # whole path component, three adjacent components, or a whole query value.
    path = source.path.split("/")
    index = 0
    while index < len(path):
        parts = path[index:index + 3]
        if len(parts) == 3 and _date_slot("-".join(parts)) is None:
            path[index:index + 3] = [None, None, None]
            index += 3
        else:
            path[index] = _date_slot(path[index])
            index += 1
    query = [(key, _date_slot(value)) if separator else (key,)
             for key, separator, value in (pair.partition("=") for pair in source.query.split("&"))]
    return cache_key(namespace, (checkpoint, principal_id, source.scheme, source.netloc,
                                  path, query, source.fragment, selector))


def _recall_layout(principal_id, url, selector, namespace, schema_type):
    from nullion import runtime_cache

    if key := _layout_key(principal_id, url, selector, namespace=namespace):
        cached = runtime_cache.get_json(namespace, key)
        if cached.hit:
            try:
                return schema_type.model_validate(cached.value)
            except ValidationError:
                pass
    return None


def recall_listing_layout(principal_id, url, selector):
    return _recall_layout(principal_id, url, selector, _LISTING_LAYOUT_CACHE, RenderedItemSchema)


def recall_detail_layout(principal_id, url, selector):
    return _recall_layout(principal_id, url, selector, _DETAIL_LAYOUT_CACHE, RenderedDetailSchema)


def remember_detail_layout(principal_id, url, selector, schema, capture):
    from nullion import runtime_cache

    if (capture.get("url") == url and capture.get("coverage", {}).get("truncated") is False
            and (key := _layout_key(principal_id, url, selector, namespace=_DETAIL_LAYOUT_CACHE))):
        runtime_cache.set_json(_DETAIL_LAYOUT_CACHE, key, schema.model_dump(), max_entries=256)


def listing_layout_matches(capture, url, limit):
    if not isinstance(capture, dict) or capture.get("url") != url:
        return False
    coverage = capture.get("coverage") or {}
    rows = capture.get("items") or []
    return (coverage.get("scope_found") is True
            and len(rows) == min(limit, coverage["candidate_count"]) > 0
            and all(row.get("title") and row.get("url") for row in rows))


def remember_listing_layout(principal_id, url, selector, schema, capture, limit):
    from nullion import runtime_cache

    if ("title" in schema.fields and "url" in schema.fields
            and listing_layout_matches(capture, url, limit)
            and capture["coverage"].get("truncated") is False
            and (key := _layout_key(principal_id, url, selector))):
        runtime_cache.set_json(_LISTING_LAYOUT_CACHE, key, schema.model_dump(), max_entries=256)


_SEMANTIC_LIST = RenderedItemSchema(
    row_selector='[itemscope][itemtype$="/ItemList"] [itemprop~="itemListElement"]',
    fields={
        "title": '[itemprop~="name"],h2,h3',
        "url": 'a[itemprop~="url"][href],a[itemprop~="item"][href],h2 a[href],h3 a[href]',
        "date_time": 'time,[itemprop~="startDate"]',
        "venue": '[itemprop~="location"]',
    },
)
_OFFER = '[itemscope][itemtype$="/Offer"]'
_PRIMARY_PRICE = '[itemprop~="price"]:not(s,s *,del,del *,strike,strike *)'
_SEMANTIC_DETAIL = RenderedDetailSchema(
    row_selector='[itemscope]:has(> [itemprop~="name"]):has(' + _OFFER + ')',
    fields=DetailFields(
        title=':scope > [itemprop~="name"]',
        price=_OFFER + ' ' + _PRIMARY_PRICE,
        availability=_OFFER + ' [itemprop~="availability"]',
        description='[itemprop~="description"]',
        ticket_url=_OFFER + ' a[itemprop~="url"][href]',
    ),
)


def semantic_listing_snapshot(selector, limit, standard_reader):
    snapshot = item_schema_snapshot(_SEMANTIC_LIST, selector, limit, unique_fields=("date_time", "venue"))
    return _semantic_or_standard(snapshot, standard_reader, 'capture.coverage?.candidate_count >= 2')


def semantic_detail_snapshot(selector, standard_reader, *, require_primary_heading=False):
    schema = _SEMANTIC_DETAIL
    if require_primary_heading:
        fields = schema.fields.model_copy(update={"title": ':scope > h1[itemprop~="name"]'})
        schema = schema.model_copy(update={"fields": fields})
    snapshot = item_schema_snapshot(schema, selector, 1, unique_scope=_OFFER,
                                    unique_fields=("price", "availability"),
                                    require_primary_heading=require_primary_heading)
    return _semantic_or_standard(snapshot, standard_reader, 'capture.coverage?.candidate_count === 1')


def _semantic_or_standard(snapshot, standard_reader, check):
    # Both reads use the same open document. A page without semantic records
    # takes the ordinary path in the same browser call.
    return f"""(() => {{
        const capture = ({snapshot})();
        return {check} ? capture : ({standard_reader});
    }})()"""


def item_schema_snapshot(schema: RenderedItemSchema | RenderedDetailSchema, selector: str | None, limit: int,
                         *, unique_fields=(), unique_scope=None, require_primary_heading=False, include_row=False):
    """Capture rendered row fields without querying hidden or unrelated content."""
    detail = isinstance(schema, RenderedDetailSchema)
    layout = schema.model_dump(exclude_none=True)
    if include_row and not detail:
        # A selected child may be a rating alone, or may appear beyond
        # the row preview. Keep it independently when the row omits it.
        if selected := layout["fields"].get("compact_text"):
            layout["fields"]["selected_text"] = selected
        layout["fields"]["compact_text"] = None
    config = json.dumps({"scope": selector, "limit": limit, "detail": detail,
                         "link_fields": _LINK_FIELDS, "unique_fields": unique_fields, "unique_scope": unique_scope,
                         "require_primary_heading": require_primary_heading,
                         **layout})
    return Template(r"""(captureRow) => {
        const plan = $plan;
        $times
        const visible = node => node?.getClientRects().length > 0
            && !node.closest('[inert],[hidden],[aria-hidden="true" i]')
            && (node.checkVisibility
                ? node.checkVisibility({opacityProperty: true, visibilityProperty: true})
                : getComputedStyle(node).visibility === 'visible');
        const root = plan.scope ? document.querySelector(plan.scope) : document.body;
        if (!visible(root)) return {url: location.href, coverage: {scope_found: false}, items: []};
        if (plan.require_primary_heading &&
            [...root.querySelectorAll('h1, [role="heading"][aria-level="1"]')].filter(visible).length !== 1) {
            return {url: location.href, coverage: {scope_found: false}, items: []};
        }
        const rows = plan.detail && root.matches(plan.row_selector)
            ? [root] : [...root.querySelectorAll(plan.row_selector)].filter(visible);
        if (plan.unique_scope && rows.some(row => [...row.querySelectorAll(plan.unique_scope)].filter(visible).length !== 1))
            return {url: location.href, coverage: {scope_found: false}, items: []};
        const owners = new Set(rows);
        const containers = new Set();
        for (const row of rows)
            for (let node = row.parentElement; node && !containers.has(node); node = node.parentElement)
                containers.add(node);
        const container = document.createElement('div');
        const recordIds = [];
        let clipped = false;
        for (let index = 0; index < Math.min(rows.length, plan.limit); index++) {
            const row = rows[index];
            const record = container.appendChild(document.createElement('article'));
            record.setAttribute('data-source-index', index);
            const times = capturedTimes(row, visible, {owners}).timestamps;
            if (times) record.setAttribute('data-nullion-times', JSON.stringify(times));
            for (const [name, selector] of Object.entries(plan.fields)) {
                const fields = selector === null ? [row] : [...row.querySelectorAll(selector)].filter(node => {
                    if (!visible(node)) return false;
                    for (let parent = node; parent && parent !== row; parent = parent.parentElement)
                        if (owners.has(parent)) return false;
                    return true;
                });
                const field = fields[0];
                if (!field) continue;
                if (plan.unique_fields.includes(name) && new Set(fields.map(node => node.innerText.trim())).size !== 1)
                    continue;
                if (plan.link_fields.includes(name)) {
                    if (field.matches('a[href]') && ['https:', 'http:'].includes(field.protocol)
                            && !field.hasAttribute('download')) {
                        if (field.href.length > 1500) { clipped = true; continue; }
                        const link = record.appendChild(document.createElement('a'));
                        link.setAttribute('href', field.href);
                        link.setAttribute('data-field', name);
                    }
                    continue;
                }
                const element = record.appendChild(document.createElement('span'));
                element.setAttribute('data-field', name);
                let text;
                const nested = !plan.detail && containers.has(field);
                if (nested || field.querySelector('[inert],[hidden],[aria-hidden="true" i]')) {
                    // Exclude hidden descendants individually, not their entire card.
                    const walker = document.createTreeWalker(field, NodeFilter.SHOW_ELEMENT | NodeFilter.SHOW_TEXT,
                        {acceptNode: node => owners.has(node) ? NodeFilter.FILTER_REJECT : NodeFilter.FILTER_ACCEPT});
                    const parts = [];
                    let lastBlock;
                    while (walker.nextNode()) {
                        const node = walker.currentNode;
                        if (node.nodeType === Node.ELEMENT_NODE) {
                            if (node.tagName === 'BR' && visible(node)) parts.push(' ');
                            continue;
                        }
                        if (!visible(node.parentElement)) continue;
                        let block = node.parentElement;
                        while (block !== field && getComputedStyle(block).display === 'inline')
                            block = block.parentElement;
                        if (lastBlock && block !== lastBlock) parts.push(' ');
                        parts.push(node.data);
                        lastBlock = block;
                    }
                    text = parts.join('').trim();
                } else {
                    text = (field.innerText || '').trim();
                }
                if (!text) { element.remove(); continue; }
                if (text.length > 500) clipped = true;
                element.textContent = text.slice(0, 500);
            }
            if (captureRow) recordIds.push(captureRow(row, record.innerHTML));
        }
        return {url: location.href, title: document.title, markup: container.innerHTML,
                ...(captureRow ? {recordIds} : {}),
                coverage: {scope_found: true, selector: plan.scope, candidate_count: rows.length,
                           truncated: clipped || rows.length > plan.limit}};
    }""").substitute(plan=config, times=CAPTURE_TIMES)


@lru_cache(maxsize=2)
def _item_fields(detail):
    from crawl4ai import JsonCssExtractionStrategy

    fields = DetailFields.model_fields if detail else (*get_args(ItemField), "selected_text")
    return JsonCssExtractionStrategy({
        "name": "Visible browser records", "baseSelector": "article",
        "baseFields": [{"name": "source_index", "type": "attribute", "attribute": "data-source-index"},
                       {"name": "captured_times", "type": "attribute", "attribute": "data-nullion-times"}],
        "fields": [{"name": name, "selector": f'[data-field="{name}"]',
                    **({"type": "attribute", "attribute": "href"} if name in _LINK_FIELDS else {"type": "text"})}
                   for name in fields],
    })


def extract_item_schema(capture, policy, *, allow_private=False, detail=False):
    from .browser_policy import BrowserPolicyViolation

    if not isinstance(capture, dict) or "markup" not in capture:
        return capture
    rows = []
    # Extract each row's declared fields. Empty rows signal incomplete evidence.
    parsed = _item_fields(detail).extract(capture["url"], capture["markup"])
    link_field = "ticket_url" if detail else "url"
    for row in parsed:
        position = int(row.pop("source_index"))
        times = _take_timestamps(row)
        if row.get("selected_text") and row["selected_text"] in row.get("compact_text", ""):
            del row["selected_text"]
        if url := row.get(link_field):
            try:
                policy.check_url(url, allow_private_host=allow_private)
            except BrowserPolicyViolation:
                row.pop(link_field)
                capture["coverage"]["truncated"] = True
            else:
                if not detail:
                    row["canonical_url"] = url
        if row:
            rows.append({"source_index": position, **row, **({"timestamps": times} if times else {})})
    coverage = capture["coverage"]
    coverage["returned_count"] = len(rows)
    coverage["truncated"] |= len(rows) != coverage["candidate_count"]
    return {"url": capture["url"], "title": capture["title"], "items": rows, "coverage": coverage}


def extract_semantic_listing(capture, policy, *, allow_private=False, limit):
    fields = extract_item_schema(capture, policy, allow_private=allow_private)
    if not isinstance(fields, dict):
        return None
    rows = fields.get("items", ())
    if len(rows) < 2 or not listing_layout_matches(fields, fields.get("url"), limit):
        return None
    # Distinct source rows can share one ticket or detail destination.
    return fields


async def read_semantic_listing(run_script, standard_reader, policy, *, selector, limit,
                                allow_private=False, expected_url=None, required_fields=frozenset()):
    """Decode semantic rows from the open document, using the normal read when they are incomplete."""
    capture = await run_script(semantic_listing_snapshot(selector, limit, standard_reader))
    if not isinstance(capture, dict) or "markup" not in capture:
        return capture, False
    structured = extract_semantic_listing(capture, policy, allow_private=allow_private, limit=limit)
    if (structured is not None and (expected_url is None or structured["url"] == expected_url)
            and all(row.keys() >= required_fields for row in structured["items"])):
        return structured, True
    return await run_script(standard_reader), False


def rendered_detail_record(capture, policy, *, allow_private=False, expected_heading=None):
    fields = extract_item_schema(capture, policy, allow_private=allow_private, detail=True)
    if not isinstance(fields, dict) or fields["coverage"].get("candidate_count") != 1:
        return None
    record = dict(fields["items"][0]) if fields["items"] else {}
    title = record.get("title")
    if not title or (expected_heading and " ".join(expected_heading.casefold().split())
                     not in " ".join(title.casefold().split())):
        return None
    page_url = fields["url"]
    policy.check_url(page_url, allow_private_host=allow_private)
    record.pop("source_index")
    record["url"] = page_url
    return {"ok": True, "url": page_url, "page": {"url": page_url, "title": fields["title"]},
            "record": record, "record_scope": "selected_root", "coverage": fields["coverage"]}


async def read_semantic_detail(run_script, standard_reader, policy, *, selector, allow_private=False,
                               expected_url=None, expected_heading=None, require_primary_heading=False):
    capture = await run_script(semantic_detail_snapshot(
        selector, standard_reader, require_primary_heading=require_primary_heading))
    if not isinstance(capture, dict) or "markup" not in capture:
        return capture, False
    record = rendered_detail_record(capture, policy, allow_private=allow_private,
                                    expected_heading=expected_heading)
    if (record is not None and (expected_url is None or record["url"] == expected_url)
            and all(record["record"].get(key) for key in ("price", "availability"))):
        return record, True
    return await run_script(standard_reader), False


@lru_cache(maxsize=2)
def _reference_strategy(listing=False):
    from crawl4ai import JsonCssExtractionStrategy

    fields = {"url": "href", "text": "data-rendered"}
    if listing:
        fields.update(group="data-group", article="data-article", lead="data-lead")
    else:
        fields.update(level="data-level", heading_link="data-heading_link", navigation_card="data-navigation-card",
                      table_row="data-table-row", table_cell="data-table-cell", selected_tab="data-selected-tab",
                      listing_candidate="data-listing_candidate", listing_content_link="data-listing_content_link",
                      listing_candidate_text="data-listing_candidate_text")
    return JsonCssExtractionStrategy({
        "name": "Visible linked listing headings" if listing else "Visible page references",
        "baseSelector": "a[href]" if listing else "a[href],[data-level]",
        "baseFields": [{"name": name, "type": "attribute", "attribute": attribute}
                       for name, attribute in fields.items()],
        "fields": [],
    })


def parse_snapshot_headings(capture):
    """Keep each heading occurrence even if the same link serves multiple records."""
    markup = capture.pop("heading_markup", None)
    if markup is not None:
        rows = _reference_strategy().extract(capture["url"], markup) if markup else ()
        capture["heading_links"] = [{"title": row["text"], "url": row["url"]} for row in rows]
        if (total := capture.pop("heading_count", len(rows))) > len(rows):
            capture["heading_links_truncated"] = {"shown": len(rows), "total": total}


@lru_cache(maxsize=2)
def _control_rows(*, navigation=False):
    from crawl4ai import JsonXPathExtractionStrategy

    def attribute(name):
        return {"name": name, "type": "attribute", "attribute": "data-" + name}

    row_fields = ("text", "record") if navigation else ("text", "captured_times")
    control_fields = ("target",) if navigation else ("kind", "label", "enabled", "selected")
    return JsonXPathExtractionStrategy({
        "name": "Visible rows and controls", "baseSelector": "//article",
        "baseFields": [attribute(name) for name in row_fields],
        "fields": [{"name": "controls", "type": "nested_list", "selector": "./span",
                    "fields": [attribute(name) for name in control_fields]}],
    })


def navigation_records(url, markup):
    """A record is context for its own captured controls only, never a result."""
    records = {}
    for row in _control_rows(navigation=True).extract(url, markup):
        if not row.get("record") or not row.get("text"):
            continue
        for control in row.get("controls", ()):
            if target := control.get("target"):
                binding = (row["record"], row["text"])
                if records.setdefault(target, binding) != binding:
                    records[target] = None
    return {target: record for target, record in records.items() if record}


def parse_control_rows(capture):
    if not isinstance(capture, dict) or "row_markup" not in capture:
        return capture
    markup = capture.pop("row_markup")
    rows = _control_rows().extract(capture["url"], markup) if markup else []
    for row in rows:
        if times := _take_timestamps(row):
            row["timestamps"] = times
        row.setdefault("text", "")
        for control in row.setdefault("controls", []):
            control.setdefault("label", "")
            for flag in ("enabled", "selected"):
                control[flag] = control.get(flag) == "true"
    capture["rows"] = rows
    return capture


def parse_page_references(capture):
    if not isinstance(capture, dict):
        return capture
    markup = capture.pop("reference_markup", None)
    if markup is None:
        return capture
    rows = _reference_strategy().extract(capture["url"], markup) if markup else []
    links, headings = [], []
    for row in rows:
        row["text"] = row.get("text") or ""
        if level := row.get("level"):
            headings.append({"level": int(level), "text": row["text"]})
        else:
            for flag in ("heading_link", "listing_candidate", "listing_content_link"):
                if row.get(flag) == "1":
                    row[flag] = True
            links.append(row)
    capture["headings"] = headings
    if "link_coverage" in capture:
        capture["links"] = links
    return capture


def parse_linked_listing(capture, limit):
    from urllib.parse import urldefrag

    if not isinstance(capture, dict):
        return capture
    markup = capture.pop("listing_references", None)
    if markup is None:
        return capture
    rows = _reference_strategy(listing=True).extract(capture["url"], markup) if markup else []
    articles, groups, leads = {}, {}, {}
    for row in rows:
        url = row["url"]
        key = urldefrag(url).url
        link = {"text": row["text"], "url": url, "heading_link": True}
        if (group := row.get("group")) is not None:
            groups.setdefault(group, {}).setdefault(key, link)
        if row.get("article"):
            articles.setdefault(key, link)
        elif row.get("lead") and not articles:
            leads.setdefault(key, link)
    article_list = {**leads, **articles} if len(articles) >= 2 and len(leads) == 1 else articles
    best = (article_list if len(article_list) >= max(2, limit)
            else max((article_list, *groups.values()), key=len))
    return {"url": capture["url"], "links": list(best.values())[:limit], "observed_count": len(best)}


def rendered_table_rows(markup):
    """Preserve literal cell text and let pandas expand merged HTML cells."""
    from io import StringIO
    from lxml import html
    import pandas as pd

    for table in html.fromstring(markup).xpath("descendant-or-self::table"):
        rows = table.xpath(".//tr")
        if not rows:
            continue
        first = rows[0].xpath("./th | ./td")
        columns = [cell.text_content() for cell in first] if first and all(c.tag == "th" for c in first) else []
        # HTML auto scope also makes a leading TH a row header in a
        # simple two-cell row. Exclude spanning and comparison columns.
        attributes = all(row.xpath(
            "./th[not(@scope) or @scope='row'][following-sibling::td]"
            "[count(../*)=2 and not(../*[@colspan or @rowspan])]"
        ) for row in rows)
        if table.xpath(".//*[@colspan or @rowspan]"):
            # Bound expansion before handing untrusted spans to the HTML reader.
            if any(not (0 < int(cell.get("colspan", "1")) <= 16 and 0 < int(cell.get("rowspan", "1")) <= 100)
                   for cell in table.xpath(".//*[@colspan or @rowspan]")):
                continue
            # Header names stay in the capture. Avoid numeric coercion, NA
            # conversion, automatic header inference and thousands separators.
            for cell in table.xpath(".//th"):
                cell.tag = "td"
            try:
                frame, = pd.read_html(StringIO(html.tostring(table, encoding="unicode")), flavor="lxml",
                                      keep_default_na=False, thousands=None, converters=dict.fromkeys(range(len(first)), str))
            except (ValueError, IndexError):
                continue
            values = list(frame.itertuples(index=False, name=None))[:len(rows)]
            if columns and len(columns) == frame.shape[1] and values:
                values[0] = columns = [label or f"#{i}" for i, label in enumerate(columns, 1)]
        else:
            values = [[cell.text_content() for cell in row.xpath("./td | ./th")] for row in rows]
        yield columns, attributes, values


@lru_cache(maxsize=1)
def _listing_fields():
    from crawl4ai import JsonXPathExtractionStrategy

    heading = "self::h1 or self::h2 or self::h3 or self::h4 or self::h5 or self::h6 or @role='heading'"
    boundary = (f"{heading} or self::article or self::section or self::li or @role='listitem' or @role='article' "
                f"or .//*[{heading} or self::article or self::li or @role='listitem' or @role='article'] or @data-listing-rows")
    linked_row = (f"//*[@data-listing-rows]/li[@data-nullion-rendered and not(.//li or .//*[{heading}]) "
                  "and count(.//a[@href])=1]//a[@href and string-length(@data-nullion-rendered)>0 "
                  "and starts-with(ancestor::li[1]/@data-nullion-rendered, @data-nullion-rendered)]")
    card = "./ancestor::*[parent::*[@data-fragment] and (self::article or self::li or @role='article' or @role='listitem')]"
    # Crawl4AI extracts the visible fields relative to the nearest single-heading
    # card. A nested recommendation must never supply its parent's date.
    single_card = card + f"[count(.//*[{heading}])=1]"
    scalar = ("self::p or self::time or @data-nullion-times or self::dd or self::div[@data-nullion-link-row] or "
              "contains(concat(' ',normalize-space(@itemprop),' '),' startDate ') or "
              "contains(concat(' ',normalize-space(@itemprop),' '),' location ')")
    return JsonXPathExtractionStrategy({
        "name": "Rendered listing sections",
        "baseSelector": "//*[self::h2 or self::h3][@data-nullion-rendered] | " + linked_row,
        "baseFields": [{"name": "title", "type": "attribute", "attribute": "data-nullion-rendered"}],
        "fields": [
            *({"name": name, "type": "attribute", "selector": "./ancestor-or-self::a[@href][1] | .//a[@href]",
               "attribute": attr} for name, attr in (("href", "href"), ("index", "data-link-index"))),
            {"name": "captured_times", "type": "attribute", "selector": "./self::a/ancestor::li[1]",
             "attribute": "data-nullion-times"},
            {"name": "row", "type": "attribute", "selector": "./self::a/ancestor::li[1]",
             "attribute": "data-nullion-rendered"},
            # A standalone block can put its subtitle before the main heading.
            # Keep that rendered sibling inside this block's record.
            {"name": "lead", "type": "attribute", "attribute": "data-nullion-rendered",
             "selector": "./self::h2[count(../h2)=1]/preceding-sibling::*[1]"
                         "[self::h3 and not(preceding-sibling::*) and not(.//a[@href])]"},
            {"name": "card", "type": "attribute", "selector": card, "attribute": "data-listing-card"},
            {"name": "card_details", "type": "nested_list", "selector": (
                f"{single_card}//*[@data-nullion-rendered and ({scalar}) and "
                f"not(ancestor::*[@data-nullion-rendered and ({scalar})]) and "
                "not(descendant-or-self::*[self::article or self::li or @role='article' or @role='listitem']) and "
                "not(ancestor::*[self::article or self::li or @role='article' or @role='listitem'][2])]"),
             "fields": [{"name": "text", "type": "attribute", "attribute": "data-nullion-rendered"},
                        {"name": "captured_times", "type": "attribute", "attribute": "data-nullion-times"}]},
            {"name": "following", "type": "nested_list", "selector": f"./following-sibling::*[@data-nullion-rendered or {boundary}]",
             "fields": [{"name": "boundary", "type": "html", "selector": f"./self::*[{boundary}]"},
                        {"name": "text", "type": "attribute", "attribute": "data-nullion-rendered"},
                        {"name": "captured_times", "type": "attribute", "attribute": "data-nullion-times"}]},
        ],
    })


def listing_sections(markup, page_url, *, include_times=False):
    from itertools import takewhile

    sections = _listing_fields().extract(page_url, f'<div data-fragment>{markup}</div>')
    for section in sections:
        index = int(section["index"]) if section.get("index") is not None else None
        if row := section.get("row"):
            yield (section["title"], section.get("href"), row, True, index) + ((_take_timestamps(section),) if include_times else ())
            continue
        if section.get("card_details"):
            details = section.get("card_details", ())
        else:
            details = takewhile(lambda item: not item.get("boundary"), section.get("following", ()))
        details = list(details)
        detail = "\n".join(row.get("text", "") for row in details).strip()
        if detail and section.get("lead"):
            detail = f'{section["lead"]} {detail}'
        result = section["title"], section.get("href"), detail, bool(section.get("card")), index
        yield result + ([stamp for part in details for stamp in _take_timestamps(part)],) if include_times else result


def virtual_items_snapshot(schema, selector, limit, options):
    from crawl4ai import VirtualScrollConfig

    config = VirtualScrollConfig(**options.model_dump())
    snapshot = item_schema_snapshot(schema, selector, limit)
    # Crawl4AI's virtual scroll configuration supplies the scroll behavior.
    # Retain separate snapshots so equal display names keep distinct URLs,
    # including when the final sampled window is short of the scroll end.
    return Template(r"""(async () => {
        const plan = $plan;
        const read = $snapshot;
        const ids = new WeakMap();
        let next = 0;
        // Recycling a DOM node with new content starts a new observation.
        const sample = () => read((row, content) => {
            const previous = ids.get(row);
            if (previous?.content === content) return previous.id;
            const id = ++next;
            ids.set(row, {id, content});
            return id;
        });
        const container = document.querySelector(plan.container_selector);
        const snapshots = [sample()];
        if (!container) return {snapshots, at_end:false};
        const done = () => container.scrollTop + container.clientHeight >= container.scrollHeight - 1;
        for (let step = 0; step < plan.scroll_count && !done(); step++) {
            const previous = container.scrollTop;
            // Background tabs can deliver the scroll event after the delay.
            // Let the page process the event before sampling its recycled rows.
            const scrolled = new Promise(resolve => {
                const finish = () => {
                    container.removeEventListener('scroll', finish);
                    clearTimeout(timer);
                    resolve();
                };
                const timer = setTimeout(finish, 1000);
                container.addEventListener('scroll', finish, {once:true});
                container.scrollTop += container.clientHeight;
                if (container.scrollTop === previous) finish();
            });
            await Promise.all([scrolled, new Promise(resolve => setTimeout(resolve, plan.wait_after_scroll * 1000))]);
            snapshots.push(sample());
            if (container.scrollTop === previous) break;
        }
        return {snapshots, at_end:done()};
    })()""").substitute(plan=json.dumps(config.to_dict()), snapshot=snapshot)


def extract_virtual_items(capture, policy, limit, *, allow_private=False):
    snapshots = capture.get("snapshots", ()) if isinstance(capture, dict) else ()
    items = {}
    first = None
    clipped = False
    for raw in snapshots:
        data = extract_item_schema(raw, policy, allow_private=allow_private)
        if not isinstance(data, dict):
            continue
        if first is None:
            first = data
        if data.get("url") != first["url"]:
            clipped = True
            break
        clipped |= bool(data.get("coverage", {}).get("truncated"))
        for row in data.get("items", ()):
            if row.get("title"):
                url = row.get("url")
                if not url:
                    clipped = True
                ids = raw.get("recordIds", ()) if isinstance(raw, dict) else ()
                position = row.get("source_index")
                if isinstance(ids, list) and type(position) is int and 0 <= position < len(ids) and type(ids[position]) is int:
                    identity = ("capture", ids[position])
                else:
                    native = row.get("record_id", row.get("id"))
                    identity = (("record", native) if type(native) in (str, int) and native != ""
                                else ("anonymous", len(items)))
                items.setdefault(identity, {**row, "capture_row_id": f"{identity[0]}:{identity[1]}"})
    if first is None or not first.get("coverage", {}).get("scope_found"):
        return first
    rows = [{**row, "source_index": index} for index, row in enumerate(list(items.values())[:limit])]
    return {**first, "items": rows, "coverage": {
        **first["coverage"], "candidate_count": len(items), "returned_count": len(rows),
        "truncated": clipped or not capture["at_end"] or len(items) > limit,
        "sampled_windows": len(snapshots),
    }}
