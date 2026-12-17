"""Public URL discovery and optional ranking of already captured browser evidence."""

from __future__ import annotations

import re
import time
from urllib.parse import unquote, urljoin
from xml.etree import ElementTree

from pydantic import BaseModel, ConfigDict, Field

from nullion.search_coverage import public_source_url
from nullion.tools import ToolInvocation, ToolResult

from .browser_policy import BrowserPolicyViolation


class SitemapRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    url: str = Field(max_length=1600, description="Exact public sitemap URL or a bare public site origin.")
    pattern: str | None = Field(default=None, max_length=160, description="Optional URL glob, such as /events/*.")
    query: str | None = Field(default=None, max_length=300, description="Optional terms for ranking candidate URLs.")
    limit: int = Field(default=20, ge=1, le=60)


_WORD = re.compile(r"[^\W_]+", re.UNICODE)


def _tokens(value):
    return _WORD.findall(value.casefold())


def rank_evidence(texts, query, *, matches_only=False):
    """Rank original indices with the search package used by Crawl4AI."""
    from rank_bm25 import BM25Plus

    corpus = [_tokens(value) for value in texts]
    query_tokens = _tokens(query)
    if not corpus or not query_tokens or not any(corpus):
        return []
    # Remove the constant offset so unrelated passages score exactly zero.
    scores = BM25Plus(corpus, delta=0).get_scores(query_tokens)
    return sorted((i for i, score in enumerate(scores) if not matches_only or score > 0),
                  key=lambda index: -scores[index])


def passage_spans(text):
    from crawl4ai.chunking_strategy import RegexChunking

    # Split at paragraph boundaries without consuming any of the captured text.
    paragraphs = RegexChunking(patterns=[r"(?<=\n)(?=\n)"]).chunk(text)
    spans = []
    offset = 0
    for paragraph in paragraphs:
        end = offset + len(paragraph)
        if paragraph.strip():
            # Overlap adjacent passages so a query token at the boundary stays searchable.
            spans.extend((start, min(start + 850, end)) for start in range(offset, end, 750))
        offset = end
    return spans


def ranked_passages(text, query):
    spans = passage_spans(text)
    order = rank_evidence([text[start:end] for start, end in spans], query, matches_only=True)
    return [spans[index] for index in order]


def captured_text_window(text, limit, query):
    """Return an exact excerpt and offsets relative to its displayed text."""
    passages = ranked_passages(text, query)
    start = 0
    if passages and passages[0][1] > limit:
        first_start, first_end = passages[0]
        start = min(max(0, first_start - 320, first_end - limit), len(text) - limit)
    end = start + limit
    return {
        "text": text[start:end],
        "text_length": len(text),
        "truncated": len(text) > limit,
        **({"captured_text_offset": start} if start else {}),
        **({"research_passage_offsets": [
            {"start": left - start, "end": right - start}
            for left, right in passages if start <= left and right <= end
        ][:6]} if passages else {}),
    }


def rank_captured_document(document, query):
    """Attach navigation hints and source offsets without rewriting the capture."""
    links = document.get("links", ())
    usable = [(index, row) for index, row in enumerate(links)
              if isinstance(row, dict) and public_source_url(row.get("url"))]
    order = rank_evidence([f"{row.get('text', '')} {unquote(row['url'])}" for _, row in usable], query)
    if order:
        document["research_link_order"] = [usable[index][0] for index in order]
    if "research_passage_offsets" not in document:
        passages = ranked_passages(document.get("text", ""), query)
        if passages:
            document["research_passage_offsets"] = [
                {"start": start, "end": end} for start, end in passages[:6]
            ]


def discover_sitemap(invocation: ToolInvocation, policy) -> ToolResult:
    from collections import deque
    from crawl4ai.deep_crawling.filters import URLPatternFilter
    from nullion.tools import _fetch_web_url_once, tool_execution_cancelled

    from .browser_tools import _fail, _ok

    try:
        request = SitemapRequest.model_validate(invocation.arguments)
        source = public_source_url(request.url)
        if source is None:
            raise ValueError("Choose a public HTTP sitemap or site origin.")
        sitemap_url = urljoin(request.url, "/sitemap.xml") if source.path in {"", "/"} else request.url
        policy.check_url(sitemap_url, allow_private_host=False)
        matcher = URLPatternFilter(request.pattern) if request.pattern else None
    except ValueError as error:
        return _fail(invocation, str(error), {"reason": "invalid_tool_arguments"})
    except BrowserPolicyViolation as error:
        return _fail(invocation, str(error), {"reason": "browser_policy_blocked"})

    pending = deque([sitemap_url])
    attempted, candidates, failed = set(), {}, []
    deadline = time.monotonic() + 10
    while pending and len(attempted) < 4 and not tool_execution_cancelled():
        url = pending.popleft()
        if url in attempted:
            continue
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            pending.appendleft(url)
            break
        attempted.add(url)
        try:
            response = _fetch_web_url_once(url, min(remaining, 4), allow_redirects=False, raw_body=True)
            if response["body_truncated"]:
                raise ValueError("Sitemap exceeded the fetch limit.")
            body = response["_body_bytes"]
            # XML document declarations are unnecessary for standard sitemaps.
            # Refuse DTDs rather than permitting expansion of publisher entities.
            declarations = body.replace(b"\x00", b"").upper()
            if b"<!DOCTYPE" in declarations or b"<!ENTITY" in declarations:
                raise ValueError("Sitemap declarations are unsupported.")
            root = ElementTree.fromstring(body)
            kind = root.tag.rsplit("}", 1)[-1]
            if kind not in {"sitemapindex", "urlset"}:
                raise ValueError("Expected an XML sitemap.")
        except (KeyError, ValueError, OSError, ElementTree.ParseError):
            failed.append(url)
            continue
        for entry in root:
            loc = entry.find("{*}loc")
            if loc is None or not (value := (loc.text or "").strip()):
                continue
            resolved = urljoin(url, value)
            target = public_source_url(resolved)
            if target is None or (target.scheme, target.netloc) != (source.scheme, source.netloc):
                continue
            if kind == "sitemapindex":
                if len(pending) < 12 and resolved not in attempted:
                    pending.append(resolved)
            elif not matcher or matcher.apply(resolved):
                candidates.setdefault(resolved, url)
    urls = list(candidates)
    if request.query and (order := rank_evidence([unquote(url) for url in urls], request.query)):
        urls = [urls[index] for index in order]
    output = {"result_kind": "sitemap_candidates", "sitemap_url": sitemap_url,
              "candidates": [{"url": url, "listed_in": candidates[url]} for url in urls[:request.limit]],
              "sitemaps_checked": len(attempted), "sitemaps_failed": len(failed),
              "truncated": bool(pending or len(urls) > request.limit)}
    if not attempted or (failed and len(failed) == len(attempted)):
        return _fail(invocation, "The sitemap could not be read.", output)
    return _ok(invocation, output)


class LinkPreviewRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    urls: list[str] = Field(min_length=1, max_length=8, description="Exact public candidate URLs to preview.")
    query: str | None = Field(default=None, max_length=300, description="Optional terms for ranking the previews.")


def preview_links(invocation: ToolInvocation, policy) -> ToolResult:
    from concurrent.futures import ThreadPoolExecutor
    from contextvars import copy_context
    from crawl4ai.utils import extract_metadata_using_lxml

    from nullion.tools import _fetch_web_url_once, tool_execution_cancelled, tool_execution_remaining_seconds
    from .browser_tools import _fail, _ok

    try:
        request = LinkPreviewRequest.model_validate(invocation.arguments)
    except ValueError as error:
        return _fail(invocation, str(error), {"reason": "invalid_tool_arguments"})

    def redirect_allowed(url):
        if tool_execution_cancelled() or tool_execution_remaining_seconds() == 0 or public_source_url(url) is None:
            return False
        try:
            policy.check_url(url, allow_private_host=False)
        except BrowserPolicyViolation:
            return False
        return True

    def read(url):
        row = {"url": url}
        try:
            if len(url) > 1600 or public_source_url(url) is None:
                return {**row, "status": "unavailable"}
            policy.check_url(url, allow_private_host=False)
            remaining = tool_execution_remaining_seconds()
            if tool_execution_cancelled() or remaining == 0:
                return {**row, "status": "cancelled"}
            timeout = 4 if remaining is None else min(4, remaining)
            # Crawl4AI parses the head. Retain the application's pinned public
            # transport rather than starting a second crawler/browser.
            response = _fetch_web_url_once(
                url, timeout, raw_body=True, max_body_bytes=65536, redirect_allowed=redirect_allowed,
            )
            final_url = response.get("page_url") or url
            if public_source_url(final_url) is None:
                return {**row, "status": "unavailable"}
            policy.check_url(final_url, allow_private_host=False)
            if response["content_type"] not in {"text/html", "application/xhtml+xml"}:
                return {**row, "status": "unavailable"}
            body = response["_body_bytes"].decode("utf-8", "replace")
            head = re.split(r"</head\s*>|<body\b", body, maxsplit=1, flags=re.IGNORECASE)[0]
            metadata = extract_metadata_using_lxml(head)
            title = (metadata.get("og:title") or metadata.get("title") or "").strip()
            description = (metadata.get("og:description") or metadata.get("description") or "").strip()
            return {**row, "page_url": final_url, "status": "available" if title or description else "unavailable",
                    **({"title": title[:300]} if title else {}),
                    **({"description": description[:650]} if description else {})}
        except (OSError, KeyError, ValueError, BrowserPolicyViolation):
            return {**row, "status": "unavailable"}

    with ThreadPoolExecutor(max_workers=3) as executor:
        futures = [executor.submit(copy_context().run, read, url) for url in dict.fromkeys(request.urls)]
        previews = [future.result() for future in futures]
    if request.query and (order := rank_evidence([
        f"{row.get('title', '')} {row.get('description', '')} {unquote(row['url'])}" for row in previews
    ], request.query)):
        ranked_indices = order
    else:
        ranked_indices = list(range(len(previews)))
    return _ok(invocation, {"result_kind": "public_link_previews", "previews": previews,
                            "ranked_indices": ranked_indices})


def public_batch_dispatcher(read, requests, parallelism):
    """Schedule reads through Crawl4AI on the already leased browser tabs."""
    from types import SimpleNamespace

    from crawl4ai import CrawlerRunConfig
    from crawl4ai.async_dispatcher import SemaphoreDispatcher

    async def crawl(_url, *, config, session_id):
        index = int(session_id)
        outcome = await read(index, requests[index])
        # The result returned by the browser carries its own typed outcome.
        return SimpleNamespace(success=True, status_code=None, outcome=outcome)

    dispatcher = SemaphoreDispatcher(semaphore_count=parallelism)
    dispatcher.crawler = SimpleNamespace(arun=crawl)
    config = CrawlerRunConfig()

    async def dispatch(index, request, semaphore):
        # Crawl4AI selects a configuration before calling the browser. Keep
        # the original request indexed by session id outside its config model.
        result = await dispatcher.crawl_url(request.url, config, str(index), semaphore)
        return getattr(result.result, "outcome", {
            "status": "failed", "requested_url": request.url, "read_kind": request.read_kind,
            "failure_reason": "source_error", "failure_scope": "invocation",
        })

    return dispatch
