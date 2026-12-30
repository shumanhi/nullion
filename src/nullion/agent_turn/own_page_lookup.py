"""Find an entry's own page while the answer is written, after a search engine stopped before its results could be opened.

The entries are then known only from the engine's list, and the next engine was asked the same broad question. Only the
writer knows which words of such a list are names, so each name is looked up as soon as it stands in the answer form,
together with the kind of thing the plan asks for. A name alone can mean something else.

A page counts only if it was opened, carries the name in its title or main heading and shows a detail of that entry, such
as its street number. No model call is involved, nothing is tried again at an engine that asked for a check, and a
failure leaves the answer as it was.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from dataclasses import replace
import logging
import re
from threading import Lock
import time

logger = logging.getLogger(__name__)

MAX_NAMES = 3
PAGES_PER_NAME = 2
LOOKUP_SECONDS = 15
# The answer is written by then. An entry without a page is still an entry.
FINISH_SECONDS = 3


def _documents(results):
    for result in results:
        output = result.output if result.status == 'completed' and isinstance(result.output, dict) else {}
        yield from (row for row in output.get('documents') or () if isinstance(row, dict))


def _titles(document):
    """What a page calls itself: its title and its main headings."""
    return [document.get('document_title') or '', *(
        row.get('text') or '' for row in document.get('headings') or () if isinstance(row, dict) and row.get('level') == 1)]


def engine_stopped(results):
    """Whether a search engine asked for a check instead of opening one of its results."""
    return any(page.get('failure_reason') == 'search_check' for result in results if isinstance(result.output, dict)
               for page in result.output.get('pages') or () if isinstance(page, dict))


def _kind(outcomes):
    """The kind of thing that the only list of the plan asks for, in the plan's words."""
    lists = [row['itemized'] for row in outcomes.values() if row.get('required') and row.get('itemized')]
    return next((field['label'] for field in lists[0]['fields'] if field.get('requested_kind')), None) if len(lists) == 1 else None


def wanted(turn):
    return bool(_kind(turn.checkpoint.outcomes)) and engine_stopped(turn.results)


def _shows_detail(item, text):
    """Whether a page shows a number or a short name that is a detail of this entry."""
    from nullion.agent_turn.link_lookup import _detail
    from nullion.evidence_alignment import title_span

    values = [value for field in item.fields if field.kind == 'fact' and not field.requested_kind
              for value in (field.value, field.statement) if isinstance(value, str)]
    # A number of the name is on every page about that name, and a year is on most pages.
    numbers = {number for value in values for number in re.findall(r'\d{3,}', value)
               if not re.fullmatch(r'20\d\d', number)} - set(re.findall(r'\d{3,}', item.title))
    return bool(numbers.intersection(re.findall(r'\d{3,}', text))
                or any(title_span(detail, text) for value in values if (detail := _detail(value, item.title))))


class OwnPages:
    """One lookup beside one writer attempt. It is used like `PreferredLinks`, for a plan that names no link of its own."""

    settled = frozenset()

    def __init__(self, turn, scope):
        from nullion.agent_turn.link_lookup import LookupRecord

        if turn.budget.link_lookup is None:
            turn.budget.link_lookup = LookupRecord()
        self.turn, self.scope, self.found = turn, scope, turn.budget.link_lookup.own_pages
        self.results = tuple(turn.results)
        self.kind = _kind(turn.checkpoint.outcomes)
        self.deadline = time.monotonic() + LOOKUP_SECONDS
        self.closed, self.executor, self.running, self.lock = False, None, [], Lock()

    def start(self):
        from nullion.agent_turn.link_lookup import link_reader
        from nullion.research_budget import current_budget

        budget = current_budget()
        if not wanted(self.turn) or not link_reader(self.turn.registry, self.scope) or budget is not None and budget.reached_call_limit:
            return None
        self.executor = ThreadPoolExecutor(max_workers=MAX_NAMES, thread_name_prefix='nullion-own-page')
        return self

    def add_name(self, name):
        from nullion.evidence_alignment import title_span
        from nullion.search_coverage import is_results_page

        name = ' '.join(name.split())
        with self.lock:
            if (self.closed or self.executor is None or not name or name in self.found or len(self.found) >= MAX_NAMES
                    or any(title_span(name, title) for document in _documents(self.results)
                           if not is_results_page(document.get('url') or '') for title in _titles(document))):
                return
            self.found[name] = []
            self.running.append(self.executor.submit(copy_context().run, self._look_up, name, len(self.found)))

    def _query(self, name):
        from nullion.agent_turn.discovery import _repeats_saved_details, _saved_details
        from nullion.agent_turn.policy import _public_read_request

        text = f'{name} {self.kind}'
        return None if _repeats_saved_details(text, _public_read_request(self.turn.state), **_saved_details(self.turn.state)) else text

    def _look_up(self, name, lane):
        from nullion.agent_turn.execution import read_pages_beside_writer
        from nullion.agent_turn.link_lookup import _OWN_SEARCH_PLACES
        from nullion.evidence_alignment import title_span
        from nullion.plugins.browser_plugin.browser_config import untried_search_page
        from nullion.search_coverage import browser_search_hits, search_result_sites

        checker = self.turn.state.get('cancellation_checker')

        def stopped():
            return self.closed or time.monotonic() >= self.deadline or bool(checker is not None and checker())

        def read(urls, sites=None):
            return {} if not urls or stopped() else read_pages_beside_writer(
                self.turn, urls, stopped=stopped, sites=sites, lane=f'own-page-{lane}')

        # The other answers of the program share these places. Without a free one the entry stays as it is.
        if not (query := self._query(name)) or not (page := untried_search_page(query, ())) or not _OWN_SEARCH_PLACES.acquire(blocking=False):
            return
        try:
            if not (searched := read([page])):
                return
            hits = [hit['url'] for hit in browser_search_hits(searched.output, include_directories=False)
                    if title_span(name, hit['title'].strip().splitlines()[0])]
            hits = list(dict.fromkeys(hits))[:PAGES_PER_NAME]
            if opened := read(hits, {url: site for url, site in search_result_sites([searched], hits).items() if site}):
                self.found[name].extend(
                    (document['url'], document.get('text') or '') for document in _documents([opened])
                    if document.get('url') and any(title_span(name, title) for title in _titles(document)))
        finally:
            _OWN_SEARCH_PLACES.release()

    def attach(self, items):
        """Give an entry without any page of its own the one that was found. Its details never change."""
        try:
            items[:] = self._attached(items)
        except Exception:
            logger.warning('Own pages could not be attached', exc_info=True)
        finally:
            self.close()

    def _attached(self, items):
        from nullion.search_coverage import is_results_page, public_source_url

        def pages(item):
            return {url for url in (item.source_url, item.listed_url, item.direct_page, *(
                link for field in item.fields for link in (field.source_url, field.value if field.kind == 'source_link' else None))) if url}

        lacking = [index for index, item in enumerate(items) if item.publishable
                   and all(map(is_results_page, pages(item.presentation)))
                   and ' '.join(item.presentation.title.split()) in self.found]
        if not lacking:
            return items
        until = min(self.deadline, time.monotonic() + FINISH_SECONDS)
        for running in self.running:
            try:
                running.result(timeout=max(0, until - time.monotonic()))
            except Exception:
                logger.debug('Own page lookup unavailable', exc_info=True)
        attached, links = list(items), []
        for index in lacking:
            item = items[index].presentation
            if url := next((url for url, text in self.found[' '.join(item.title.split())]
                            if public_source_url(url) and not is_results_page(url) and url not in links and _shows_detail(item, text)), None):
                attached[index] = replace(items[index], presentation=replace(item, listed_url=url, listed_url_opened=True))
                links.append(url)
        if links:
            # Later link checks accept these beside the pages that were opened.
            ledger = self.turn.checkpoint.discovered_sources or {}
            self.turn.checkpoint.discovered_sources = {**ledger, 'preferred_links': list(dict.fromkeys(
                (*ledger.get('preferred_links', ()), *links)))}
        return attached

    def close(self):
        """Stop reads that no longer have an answer to join."""
        self.closed = True
        if self.executor is not None:
            self.executor.shutdown(wait=False, cancel_futures=True)
