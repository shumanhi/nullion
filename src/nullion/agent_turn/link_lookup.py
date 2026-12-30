"""Find one extra link per listed item while the final answer is being written.

The plan names the site and the kind of page, both from the user's own request or
saved preference. Nothing here knows any particular kind of item, page or site. A plan
without such a link starts no work. A saved wish can name a site that the plan gives no
address for. Then the addresses on the pages that were read, or else the results of the
first search, show which site that is. If none does, the link stays with the normal search.
The plan can also give the site's own search address. It is asked beside the search
engine, and the first page that fits is used, so it can add a link but never cost one.

Names come from records already dated inside the requested window, and from the answer
as it is being written, so the reads can overlap the writer. Other picks are looked up
once they are known, within a short limit. No model call is involved. A link is used only if the page is on that site
and its title is just the item's name with that word. The title must also repeat a detail
of the item, such as the service it was found on, or its year. Without any of that the link
is shown with a mark, because another item can have the same name. A conflicting year rejects
the page. The title comes from the opened page, or from a heading in the site's own
results. A search engine's result is always opened. Failure leaves the answer as it was.
"""
from __future__ import annotations

from collections import Counter, deque
from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
import json
import logging
import re
from threading import BoundedSemaphore, Lock
import time
from urllib.parse import quote_plus, unquote, urlsplit

from nullion.research_item_review import Work, link_matches, link_target_on, names_link_target

logger = logging.getLogger(__name__)

MAX_LOOKUP_NAMES = 8
# The site's own searches run side by side, so a slow one holds back only its own items.
OWN_SEARCHES = 3
# The browser refuses calls above its limit for the whole program. All answers together keep
# to this many of the site searches, to leave room for other work.
_OWN_SEARCH_PLACES = BoundedSemaphore(4)
# The answer is ready once the writer returns. Allow a short wait for reads in progress.
FINISH_SECONDS = 4
# Picks whose names were not known before the answer get one bounded lookup. Optional links
# never hold back one request's answer for longer than this in all, however many drafts it takes.
LATE_SECONDS = 6
LOOKUP_SECONDS = 25
# A cell repeated down a whole table, such as a format or language, identifies nothing.
COMMON_CELL_SHARE = .8


def lookup_fields(outcomes):
    """Links whose site and kind of page the plan names, or can still name, by outcome."""
    return {key: fields for key, row in outcomes.items()
            if row.get('required') and (fields := [
                field for field in (row.get('itemized') or {}).get('fields', ())
                if field.get('kind') == 'source_link' and (names_link_target(field) or _can_name_a_site(field))])}


def _can_name_a_site(field):
    """A saved or stated wish for a separate page, with a label that has room for a site and a title word."""
    return bool(field.get('lookup_preference') and field.get('link_authority') == 'publisher' and not field.get('required', True)
                and 2 <= len(re.findall(r'[\w-]+', field.get('label') or '')) <= 4)


def _seen_addresses(results):
    """Every address on the pages that were read, each publisher once."""
    from nullion.evidence_alignment import publisher_key

    seen = {}
    for result in results:
        output = result.output if result.status == 'completed' and isinstance(result.output, dict) else {}
        for document in output.get('documents') or ():
            if isinstance(document, dict):
                for url in (document.get('url'), *(link.get('url') for link in document.get('links') or () if isinstance(link, dict))):
                    if isinstance(url, str) and url.startswith('https://'):
                        seen.setdefault(publisher_key(url), url)
    return tuple(seen.values())


def _detail(value, name):
    """A short name-like value, never a date, a number or a text with the item's own name."""
    from nullion.evidence_alignment import title_key, title_span
    from nullion.research_dates import calendar_day_parts

    value = value.strip() if isinstance(value, str) else ''
    return value if (len(value) <= 40 and any(map(str.isalpha, value)) and not any(map(str.isdigit, value))
                     and title_key(value) and not title_span(name, value) and not calendar_day_parts(value)) else None


def candidates(outcome, results):
    """Works dated inside the window with their other row cells, most listed first."""
    from nullion.evidence_alignment import title_key
    from nullion.research_dates import _YEAR
    from nullion.research_evidence_nodes import dated_listing_rows, displayed_table_rows

    windows = [field['date_window'] for field in outcome['itemized']['fields'] if field.get('date_window')]
    window_years = {str(window[edge])[:4] for window in windows for edge in ('start', 'end') if window.get(edge)}
    pages, shown, details, years = Counter(), {}, {}, {}
    for result in results if windows else ():
        output = result.output if result.status == 'completed' and isinstance(result.output, dict) else {}
        for document in output.get('documents') or ():
            if not isinstance(document, dict) or not (records := dated_listing_rows(document, windows)):
                continue
            rows = dict(displayed_table_rows(document, document['table_text']))
            cells = Counter(value.strip() for row in rows.values() for value in set(row.values()) if isinstance(value, str))
            names = set()
            for offset, name, _ in records:
                if not (key := title_key(name)):
                    continue
                names.add(key)
                shown.setdefault(key, name)
                row = [value.strip() for value in rows[offset].values() if isinstance(value, str)]
                details.setdefault(key, set()).update(
                    value for value in row if _detail(value, name)
                    and (len(rows) < 3 or cells[value] <= COMMON_CELL_SHARE * len(rows)))
                years.setdefault(key, set(window_years)).update(year for value in row for year in _YEAR.findall(value))
            pages.update(names)
    # Names with another cell come first. The item's own facts can still tell the others apart.
    return tuple(Work(shown[key], frozenset(details[key]), frozenset(years[key])) for key, _ in sorted(
        pages.most_common(), key=lambda page: not details[page[0]]))[:MAX_LOOKUP_NAMES]


def _best_hit(work, field, hits):
    """The search result to open. Its text can add an address or a view count, and cut the title short.

    The opened page's own title decides on the link, so a result only needs one fitting line.
    """
    likely = None
    for url, text, site in hits:
        target = f'https://{site}/' if site else url
        for line in (text or '').splitlines():
            title = re.sub(r'(?:[|·•]|\s[–—-]\s)[^|·•]*(?:…|\.\.\.)\s*$', '', line)
            if link_matches(work, field, title, target):
                return url, site
            if likely is None and link_matches(work, field, title, target, proven=False):
                likely = url, site
    return likely


def _plain_address(url):
    """Whether an address leads where it says, so that a page can be linked without opening it."""
    parts = urlsplit(url)
    return parts.scheme == 'https' and parts.netloc == parts.hostname and '//' not in unquote(url.partition('://')[2])


def _own_search_page(field, url):
    """Whether this is another search on the site, such as a suggested one, and not a result."""
    before, _, _ = field.get('link_search', '').partition('{searchTerms}')
    try:
        search, page = urlsplit(before), urlsplit(url)
    except ValueError:
        return True  # Never open an address that cannot be read.
    # The site can answer on another of its hosts, such as www. A result is on the site in any case.
    return bool(before) and (page.path.rstrip('/') == search.path.rstrip('/') if search.query
                             else page.path.startswith(search.path))


def link_reader(registry, scope):
    """The page reader these lookups can use, or None. Other links then go through the normal search."""
    from nullion.policy import SentinelMode
    from nullion.tools import ToolSideEffectClass, _load_sentinel_policy

    if _load_sentinel_policy().mode is SentinelMode.ASK_ALL:
        # Nothing in the turn waits for this read, so it must never ask for approval.
        return None
    name = 'browser_read_pages'
    if (name not in (scope.get('selected_tool_names') or ())
            or scope.get('public_source_scope') in ('supplied_only', 'listed_items')):
        return None
    try:
        spec = registry.get_spec(name)
    except KeyError:
        return None
    return spec if (spec.side_effect_class is ToolSideEffectClass.READ and not spec.requires_approval
                    and spec.independent_batch == ('pages', 'independent_pages')) else None


def start_lookup(prepared, attempt):
    """Start one lookup per answer attempt, only where this answer may search the public web.

    The writer owns that permission. An answer that also used an account must not
    send its details to a search page. A failure here never affects the answer.
    """
    from nullion.agent_turn.own_page_lookup import OwnPages
    from nullion.request_outcomes import research_has_account_reads

    turn, writer = prepared.turn, prepared.writer
    if attempt.preferred_links is not None or not writer.item_links or writer.sections or writer.required_action:
        return
    try:
        if not research_has_account_reads(turn.results, turn.budget.source_completed, turn.registry):
            lookup = PreferredLinks if lookup_fields(turn.checkpoint.outcomes) else OwnPages
            attempt.preferred_links = lookup(turn, prepared.source.scope).start()
    except Exception:
        logger.warning('Preferred link lookup could not start', exc_info=True)


def _without_year(title):
    return re.sub(r'\s*[(（]\s*\d{4}\s*[)）]\s*$', '', ' '.join(title.split()))


class WrittenNames:
    """Follows the answer form and hands on the name of each item as soon as it is written."""

    _NAME = re.compile(r'"name"\s*:\s*("(?:[^"\\]|\\.)*")')

    def __init__(self, form_name, add):
        self._form_name, self._add, self._text, self._read, self.closed = form_name, add, '', 0, False

    def start(self):
        self._text, self._read = '', 0

    def feed(self, name, delta):
        if self.closed or name != self._form_name:
            return
        self._text += delta
        if '"' not in delta:
            return
        while match := self._NAME.search(self._text, self._read):
            self._read = match.end()
            self._add(json.loads(match[1]))

    def close(self):
        self.closed = True


class LookupRecord:
    """What one request already searched, opened and waited for. Every draft of its answer shares it."""

    def __init__(self):
        # Searches and results by name, field, and whether the site itself was asked.
        self.searched, self.hits, self.opened, self.found = set(), {}, {}, {}
        # Pages that the site's own results show under a whole title, by name and field.
        self.headed = {}
        # Names whose search and page read both finished, with or without a link.
        self.finished = set()
        # The wanted links with the site that their label turned out to name, or None. By label and saved words.
        self.targets = {}
        self.waited = 0.0
        # The pages found for an entry that only a search engine's list showed, by name, see own_page_lookup.
        self.own_pages = {}


class PreferredLinks:
    """One background lookup, owned by one writer attempt."""

    def __init__(self, turn, scope):
        if turn.budget.link_lookup is None:
            turn.budget.link_lookup = LookupRecord()
        self.record = turn.budget.link_lookup
        # Items and fields that need no other search.
        self.settled = set()
        self.turn = turn
        self.scope = scope
        self.fields = lookup_fields(turn.checkpoint.outcomes)
        self.works = {}
        # The turn can append receipts while this lookup runs.
        self.results = tuple(turn.results)
        self.deadline = time.monotonic() + LOOKUP_SECONDS
        self.closed = False
        self.executor = self.future = None
        self.naming = Lock()  # The first search settles the site for all names.
        self.naming_queue = Lock()
        self.written, self.known = deque(), set()
        self.following = self.seen = None

    def start(self):
        from nullion.research_budget import current_budget

        if not self.fields or not link_reader(self.turn.registry, self.scope):
            return None
        if (budget := current_budget()) is not None and budget.reached_call_limit:
            # The turn has to report that it ran out of research, or ask for more. Do not add reads.
            return None
        self.executor = ThreadPoolExecutor(max_workers=2 * (OWN_SEARCHES + 1), thread_name_prefix='nullion-preferred-link')
        self.future = self.executor.submit(copy_context().run, self._look_up_dated)
        return self

    def add_name(self, name):
        """Look up an item that the writer just named. Names that come while a search runs share the next one."""
        with self.naming_queue:
            if (self.executor is None or self.closed or not (name := _without_year(name)) or name in self.known
                    or len(self.known) >= MAX_LOOKUP_NAMES):
                return
            self.known.add(name)
            self.written.append(name)
            if self.following is None or self.following.done():
                self.following = self.executor.submit(copy_context().run, self._look_up_written)

    def _look_up_written(self):
        self._wait(self.future, LOOKUP_SECONDS)  # Names from a dated list may be the same.
        while not self.closed and time.monotonic() < self.deadline:
            with self.naming_queue:
                names = [self.written.popleft() for _ in range(len(self.written))]
                if not names:
                    self.following = None
                    return
            dated = {work.name for works in self.works.values() for work in works}
            self._look_up([(Work(name), field) for name in names if name not in dated
                           for fields in self.fields.values() for field in fields], self.deadline)

    def _target(self, field):
        """The wanted link with its site, if the plan, a page that was read or an earlier search gives it."""
        if names_link_target(field):
            return field
        key = (field['label'], field['lookup_request_excerpt'])
        if key not in self.record.targets:
            if self.seen is None:
                self.seen = _seen_addresses(self.results)
            if found := link_target_on(field, self.seen):
                self.record.targets[key] = found
        return self.record.targets.get(key)

    def _find_target(self, work, field, deadline):
        """Settle which site a label names by one search for this item, when no page that was read shows it."""
        from nullion.plugins.browser_plugin.browser_config import browser_search_page
        from nullion.search_coverage import browser_search_hits, search_result_sites

        key = (field['label'], field['lookup_request_excerpt'])
        with self.naming:
            if key not in self.record.targets:
                found = None
                if page := browser_search_page(f"{work.name} {field['label']}"):
                    if not (searched := self._read([page], deadline, [(work, field)], lane=None)):
                        return None  # Nothing was read, so nothing is settled.
                    hits = [hit['url'] for hit in browser_search_hits(searched.output, include_directories=False)]
                    sites = search_result_sites([searched], hits)
                    found = link_target_on(field, [f'https://{sites[url]}/' if sites.get(url) else url for url in hits])
                self.record.targets[key] = found
            return self.record.targets[key]

    def _look_up_dated(self):
        # Reading the dates of a long table takes seconds, so it belongs beside the writer too.
        self.works = {key: candidates(self.turn.checkpoint.outcomes[key], self.results) for key in self.fields}
        self._look_up([(work, field) for key, fields in self.fields.items() for work in self.works[key]
                       for field in fields], self.deadline)

    def _fits(self, work, field):
        url, title = self.record.found.get((work.name, field['id']), (None, None))
        return bool(url and link_matches(work, field, title, url))

    def _headed(self, work, field):
        """The first page in the site's own results whose whole title already proves the link."""
        return next((page for page in self.record.headed.get((work.name, field['id']), ())
                     if link_matches(work, field, page[1], page[0])), None)

    def _read(self, urls, deadline, wanted, *, lane, sites=None):
        from nullion.agent_turn.execution import read_pages_beside_writer

        checker = self.turn.state.get('cancellation_checker')

        def stopped():
            return (self.closed or time.monotonic() >= deadline or bool(checker is not None and checker())
                    # The other search was faster.
                    or all(self._fits(work, field) for work, field in wanted))

        return {} if not urls or stopped() else read_pages_beside_writer(
            self.turn, urls, stopped=stopped, sites=sites, lane=lane)

    def _search(self, wanted, deadline, *, lane):
        """Search for each name once, on the site itself or with a search engine."""
        from nullion.plugins.browser_plugin.browser_config import browser_search_page
        from nullion.plugins.browser_plugin.browser_reads import MAX_PAGE_READ_BATCH
        from nullion.search_coverage import browser_search_hits, requested_addresses, search_result_sites

        own, queries = lane is not None, {}
        for work, field in wanted:
            identity, words = (work.name, field['id'], own), f"{work.name} {field['link_word']}"
            if identity not in self.record.searched and len(queries) < MAX_PAGE_READ_BATCH and (
                    page := field.get('link_search', '').replace('{searchTerms}', quote_plus(words)) if own
                    else browser_search_page(f"{words} site:{field['link_site']}")):
                queries.setdefault(page, (identity, field))
        if not (searched := self._read(list(queries), deadline, wanted, lane=lane)):
            return
        requested = requested_addresses(searched.output)
        if own:
            # Only links that the page shows as an entry count, never its menus or suggested searches.
            hits = [(document.get('url'), link['url'], link.get('text'), None, link.get('heading_link') is True)
                    for document in searched.output.get('documents') or () if isinstance(document, dict)
                    for link in document.get('links') or () if isinstance(link, dict) and link.get('url')
                    and (link.get('heading_link') is True or link.get('listing_content_link') is True)]
        else:
            found = list(browser_search_hits(searched.output, include_directories=False))
            sites = search_result_sites([searched], [hit['url'] for hit in found])
            hits = [(hit['source_page_url'], hit['url'], hit['title'], sites.get(hit['url']), False) for hit in found]
        for source, url, title, site, heading in hits:
            identity, field = queries.get(requested.get(source), (None, None))
            if identity and not (own and _own_search_page(field, url)):
                self.record.hits.setdefault(identity, []).append((url, title, site))
                if heading and not re.search(r'(?:…|\.\.\.)\s*$', title or '') and _plain_address(url):
                    # The site shows this page under its whole title, so there is nothing more to read on it.
                    self.record.headed.setdefault(identity[:2], []).append((url, title))
        self.record.searched.update(queries[page][0] for page in requested.values() if page in queries)

    def _look_up(self, wanted, deadline):
        """Ask the search engine, and beside it the site itself. No search waits for another."""
        wanted = [(work, target) for work, field in wanted
                  if (target := self._target(field) or self._find_target(work, field, deadline))]
        names = deque(dict.fromkeys(work.name for work, field in wanted if field.get('link_search')))
        # The page reader opens two pages of one site at a time.
        together = 1 if len(names) <= OWN_SEARCHES else 2

        places = _OWN_SEARCH_PLACES

        def ask_the_site(lane):
            # One search waits for a free place. The others only help when there is room.
            if not (places.acquire(timeout=max(0, deadline - time.monotonic())) if lane == 0
                    else places.acquire(blocking=False)):
                return
            try:
                while names and not self.closed and time.monotonic() < deadline:
                    taken = set()
                    while len(taken) < together:
                        try:
                            taken.add(names.popleft())
                        except IndexError:
                            break
                    self._follow([(work, field) for work, field in wanted if field.get('link_search') and work.name in taken],
                                 deadline, lane=f'site-search-{lane}')
            finally:
                places.release()

        beside = [self.executor.submit(copy_context().run, ask_the_site, lane) for lane in range(min(OWN_SEARCHES, len(names)))]
        self._follow(wanted, deadline, lane=None)
        for search in beside:
            search.result()

    def _follow(self, wanted, deadline, *, lane):
        from nullion.plugins.browser_plugin.browser_reads import MAX_PAGE_READ_BATCH

        own = lane is not None
        self._search(wanted, deadline, lane=lane)
        chosen, sites = {}, {}
        for work, field in wanted:
            identity = work.name, field['id'], own
            if own and not self._fits(work, field) and (page := self._headed(work, field)):
                self.record.found[identity[:2]] = page
                self.record.finished.add(identity[:2])
            if self._fits(work, field):
                continue
            best = _best_hit(work, field, self.record.hits.get(identity, ()))
            if best and len(chosen) < MAX_PAGE_READ_BATCH:
                chosen[identity[:2]], site = best
                if site:
                    sites[best[0]] = site
            elif not best and not own and identity in self.record.searched:
                self.record.finished.add(identity[:2])
        opened = self._read([url for url in dict.fromkeys(chosen.values()) if url not in self.record.opened],
                            deadline, wanted, lane=lane, sites=sites)
        if opened:
            self._keep_opened(opened)
        for work, field in wanted:
            identity = work.name, field['id']
            # A page that failed is not opened again, and leaves the item to the normal search.
            if page := self.record.opened.get(chosen.get(identity)):
                if link_matches(work, field, page[1], page[0]) and not (own and _own_search_page(field, page[0])):
                    self.record.found[identity] = page
                elif own:
                    # The site's own search settles nothing with a page that does not fit. One with only the name can still help.
                    if link_matches(work, field, page[1], page[0], proven=False):
                        self.record.found.setdefault(identity, page)
                    continue
                else:
                    self.record.found.setdefault(identity, page)
                self.record.finished.add(identity)

    def _keep_opened(self, opened):
        pages = {page.get('requested_url'): page for page in opened.output.get('pages') or () if isinstance(page, dict)}
        shown = {document.get('url'): document.get('document_title')
                  for document in opened.output.get('documents') or () if isinstance(document, dict)}
        for url, page in pages.items():
            if self.record.opened.get(url):
                continue  # The other search already read this page.
            destination = page.get('page_url')
            self.record.opened[url] = ((destination, shown.get(destination))
                                       if page.get('status') == 'completed' and destination else None)

    @staticmethod
    def _wait(future, seconds):
        try:
            future.result(timeout=seconds)
        except Exception:
            logger.debug('Preferred link lookup unavailable', exc_info=True)

    def _service(self, item, details):
        """The one service or site that the user named and this item comes from, as the user and the plan write it."""
        from nullion.evidence_alignment import named_sources_of, title_span

        plan = (self.turn.checkpoint.outcomes.get(item.outcome_id) or {}).get('itemized') or {}
        if any(title_span(text, detail) for source in plan.get('named_sources') or ()
               for text in (source['name'], source['quote']) for detail in details):
            return set()  # A reviewed field already says it. The page it came from cannot add another.
        titles = {document.get('url'): document.get('document_title') or '' for result in self.results
                  if isinstance(result.output, dict) for document in result.output.get('documents') or ()
                  if isinstance(document, dict)}
        for url in filter(None, (item.presentation.listed_url, item.presentation.source_url)):
            owners = named_sources_of(plan.get('named_sources') or (), url, titles.get(url, ''))
            if owners:
                # A page about two of them does not say which one has the item.
                return {text for source in plan['named_sources'] if [source['name']] == [*owners]
                        for text in (source['name'], source['quote'])}
        return set()

    def _work(self, item):
        """The item's own details, and whether they add to what was already looked up.

        The dated row belongs to the item when the title starts with that name.
        A guide's heading can add the service and date after the name.
        """
        from nullion.evidence_alignment import title_span
        from nullion.research_dates import _YEAR

        title, fields = item.presentation.title, item.presentation.fields
        years = {str(field.source_day.year) for field in fields if field.source_day}
        years.update(str(field.ordering_year) for field in fields if field.ordering_year)
        years.update(_YEAR.findall(title))
        # Prose can mention the year of another version.
        years.update(field.value for field in fields if isinstance(field.value, str) and _YEAR.fullmatch(field.value))
        name = _without_year(title)
        details = {field.value.strip() for field in fields
                   if field.kind == 'fact' and not field.included_in_listing and _detail(field.value, name)}
        details.update(self._service(item, details))
        rows = [work for work in self.works.get(item.outcome_id, ())
                if (span := title_span(work.name, title)) and span[0] == 0
                and (span[1] == len(title) or title[span[1]:].lstrip()[:1] in ':：(（')]
        if rows:
            row = max(rows, key=lambda work: len(work.name))
            return Work(row.name, row.details | details, row.years | years), not (
                details <= row.details and years <= row.years)
        return Work(name, frozenset(details), frozenset(years)), bool(details or years)

    def attach(self, items):
        """Fill only empty preferred links. Eligibility and other fields never change."""
        try:
            attached = self._attached(items)
        except Exception:
            logger.warning('Preferred links could not be attached', exc_info=True)
        else:
            items[:] = attached
        finally:
            self.close()

    def _attached(self, items):
        from dataclasses import replace

        from nullion.evidence_alignment import title_key

        outcomes = self.turn.checkpoint.outcomes
        empty = {}
        for index, item in enumerate(items):
            plan = (outcomes.get(item.outcome_id) or {}).get('itemized')
            if (item.publishable and item.outcome_id in self.fields and plan
                    and len(plan['fields']) == len(item.presentation.fields)):
                wanted = {field['id'] for field in self.fields[item.outcome_id]}
                if slots := {spec['id']: (position, spec) for position, (spec, field) in enumerate(
                        zip(plan['fields'], item.presentation.fields, strict=True))
                        if spec['id'] in wanted and not field.statement and (field.value is None or self._elsewhere(spec, field.value))}:
                    empty[index] = slots
        if not empty:
            return items
        started = time.monotonic()
        deadline = started + max(0, LATE_SECONDS - self.record.waited)
        for running in filter(None, (self.future, self.following)):
            self._wait(running, max(0, min(FINISH_SECONDS, deadline - started) - (time.monotonic() - started)))
        works = {index: self._work(items[index]) for index in empty}
        # A service cannot tell two items with one name apart. Only the year in the title can.
        # One captured record shown in two lists is still one item.
        names = Counter(name for name, *_ in {
            (title_key(self._work(item)[0].name), item.record_key, item.presentation.title) for item in items})
        works = {index: (replace(work, details=frozenset()) if names[title_key(work.name)] > 1 else work, more)
                 for index, (work, more) in works.items()}
        # A page can prove nothing about an item without a year or a detail to compare.
        def link(work, key, spec):
            """(address, whether only the name says that it fits), or None."""
            url, title = self.record.found.get((work.name, key), (None, None))
            if not url or not (spec := self._target(spec)):
                return None
            if link_matches(work, spec, title, url):
                return url, False
            # Two picks with one name cannot both have it, and any year in the title would speak for another item.
            alike = names[title_key(work.name)] == 1 and link_matches(
                replace(work, years=frozenset({''})), spec, title, url, proven=False)
            return (url, True) if alike else None

        # A page opened before the item's own facts were known can turn out not to fit.
        late = [index for index, (work, more) in works.items() if any(
                (more or (work.name, key) not in self.record.finished) and not ((found := link(work, key, spec)) and not found[1])
                for key, (_, spec) in empty[index].items())][:MAX_LOOKUP_NAMES]
        if late and time.monotonic() < deadline:
            self._wait(self.executor.submit(
                copy_context().run, self._look_up,
                [(works[index][0], spec) for index in late for _, spec in empty[index].values()],
                deadline), max(0, deadline - time.monotonic()))
        self.record.waited += time.monotonic() - started
        attached, links = list(items), []
        # An ordinary word of the label can also be the name of some site. Such a site decides nothing before a page on it fits.
        sure = {(items[index].outcome_id, key) for index, slots in empty.items() for key, (_, spec) in slots.items()
                if names_link_target(spec) or link(works[index][0], key, spec)}
        for index, slots in empty.items():
            work, item = works[index][0], items[index]
            fields = list(item.presentation.fields)
            for key, (position, spec) in slots.items():
                if (item.outcome_id, key) not in sure:
                    continue
                if (work.name, key) in self.record.finished:
                    self.settled.add((item.identity, item.presentation.title, key))
                if found := link(work, key, spec):
                    fields[position] = replace(fields[position], value=found[0], source_url=found[0], link_authority='publisher',
                                               included_in_listing=False, named_alike=found[1])
                    links.append(found[0])
                elif fields[position].value is not None:
                    fields[position] = replace(fields[position], value=None, source_url=None, included_in_listing=False)
            if fields != list(item.presentation.fields):
                attached[index] = replace(item, presentation=replace(item.presentation, fields=tuple(fields))).for_plan(
                    outcomes[item.outcome_id]['itemized'])
        if links:
            checkpoint = self.turn.checkpoint
            ledger = checkpoint.discovered_sources or {}
            # Later link checks accept these beside the pages that were opened.
            checkpoint.discovered_sources = {**ledger, 'preferred_links': list(dict.fromkeys(
                (*ledger.get('preferred_links', ()), *links)))}
        return attached

    def _elsewhere(self, spec, url):
        """Whether a link that was filled in leads to another site than the wanted one."""
        from nullion.evidence_alignment import same_publisher

        return bool((target := self._target(spec)) and not same_publisher(f"https://{target['link_site']}/", url))

    def close(self):
        """Stop reads that no longer have an answer to join."""
        self.closed = True
        if self.executor is not None:
            self.executor.shutdown(wait=False, cancel_futures=True)
