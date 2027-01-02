"""Render vetted research items into the common user-message contract."""
from dataclasses import dataclass, replace
from datetime import date, datetime
from html import unescape
import re
from urllib.parse import urldefrag, urlsplit

from mistune.core import BlockState
from mistune.renderers.markdown import MarkdownRenderer

from nullion.artifacts import literal_attachment_text
from nullion.chat_text import ReplySection, UserMessage, render_user_message
from nullion.item_values import without_full_stop
from nullion.redaction import redact_text


@dataclass(frozen=True)
class ResearchItemField:
    label: str
    kind: str
    value: str | None
    included_in_listing: bool = False
    source_url: str | None = None
    statement: str | None = None
    outside_date_window: bool = False
    link_authority: str | None = None
    # The linked page has the item's name, and nothing else on it says that it is about this item.
    named_alike: bool = False
    date_unconfirmed: bool = False
    # The unconfirmed passage itself writes only days outside the requested period.
    other_day: bool = False
    # The writer says so too, from all it read. Only both together tell another day from a beginning, an end or one of several.
    surely_other_day: bool = False
    # The unconfirmed value holds for something other than the request, such as a price for other days or more people.
    other_scope: bool = False
    source_day: date | None = None
    # Canonical local start of a confirmed scheduled occurrence, independent of its display.
    occurrence: str | None = None
    additional_starts: tuple[str, ...] = ()
    # Lower precision than a source day. Used only for ordering, never eligibility.
    ordering_year: int | None = None
    listed_interval: bool = False
    day_only: bool = False
    # What the cited passage says beyond the first start: place, closing time, further shows or a rhythm.
    schedule_note: str | None = None
    # Whether that note gives the start time itself. Otherwise the time stands before it.
    note_has_time: bool = True
    # The page proves the day, but not every time in that note. Without a note, times were left out.
    note_unsure: bool = False
    opened_item_link: bool = False
    statement_ref: str | None = None
    opened_item_origin: bool = False
    # The cited cell behind a literal value, so one cell is not shown under two labels.
    value_ref: str | None = None
    # Facts beside this value whose page does not show that they are this item's, each with its page.
    unclear: tuple[tuple[str, str], ...] = ()
    # A submitted fact of this detail is not on its page, or the page gives it to another item.
    refused: bool = False
    # A holiday that the requested period falls on, when the page gives only its usual hours.
    special_day: str | None = None
    # The kind of item that was asked for. The reader knows it, so only what goes beyond it is shown.
    requested_kind: bool = False
    # The writer's own judgment speaks of a detail that is shown with a mark.
    rests_on_open: bool = False

    @property
    def confirmed(self) -> bool:
        """A displayed endpoint alone does not confirm an interval."""
        return self.value is not None and not self.date_unconfirmed


@dataclass(frozen=True)
class ResearchItem:
    title: str
    source_url: str
    fields: tuple[ResearchItemField, ...]
    listing_excerpt: str
    related_links: tuple[str, ...] = ()
    listed_url: str | None = None
    listed_url_opened: bool = False
    unconfirmed_eligibility: tuple[str, ...] = ()
    publisher_site_name: str | None = None
    source_is_supporting: bool = False
    # Set by the review when something new was asked for and this item is not new.
    older_date: str | None = None
    # A place that no page read shows to be running now. It stays in the answer with a note.
    maybe_closed: bool = False
    # Requested details of a named item in a comparison that no page gave.
    open_details: tuple[str, ...] = ()

    @property
    def starts(self):
        return tuple(t for f in self.fields if f.occurrence for t in (f.occurrence, *f.additional_starts))

    @property
    def direct_page(self):
        return next((field.value for field in self.fields
                     if field.kind == 'source_link' and (field.link_authority == 'item_page' or field.opened_item_link)
                     and field.confirmed and field.value == field.source_url), None)

    @property
    def cite_origin(self):
        """Keep the discovery page when it still contributes to this item."""
        if not self.source_is_supporting or self.listing_excerpt or self.direct_page in (None, self.source_url):
            return True
        return any((field.source_url or self.source_url) == self.source_url
                   for field in self.fields if field.value or field.statement)


def _inline(value):
    """Words from a page or a plan, as plain text. They never format the reply or attach a file."""
    return re.sub(r'([\\*_`\[\]<>|])', r'\\\1', literal_attachment_text(' '.join(redact_text(value).split())))


def _item_heading(item, width=180):
    """Keep browser metadata in the citation, leaving the captured name intact."""
    title = unescape(_listing_heading(item.title) if item.listed_url else item.title).strip()
    prefix, separator, name = title.partition(': ')
    if separator and name.strip():
        host = (urlsplit(item.source_url).hostname or '').removeprefix('www.')
        if host and prefix.casefold().removeprefix('www.') == host:
            title = name.strip()
    # Keep the original ID and exact title for evidence and grouping.
    # Only the rendered label needs a compact width.
    if len(title) > width:
        from textwrap import shorten
        display = shorten(title, width=width, placeholder='…')
        title = display[:-1].rstrip(' -–—|,;:·&(') + '…' if display != '…' else title[:width - 1] + '…'
    return _inline(title)


def _item_headings(items):
    """Shop names can fill several lines. Shorten each, unless two items would then look the same.

    A news headline is one sentence. It is only a little longer than the short form, so it stays whole."""
    from collections import Counter

    short = [_item_heading(item, 80 if len(item.title) > 110 else 110) for item in items]
    seen = Counter(short)
    return [name if seen[name] == 1 else _item_heading(item) for item, name in zip(items, short, strict=True)]


def _listing_heading(title):
    """Remove a single Markdown list marker without interpreting the name as markup."""
    from markdown_it import MarkdownIt

    tokens = MarkdownIt('commonmark').parse(title)
    if (len(tokens) == 7 and tokens[0].type == 'ordered_list_open' and tokens[3].type == 'inline'
            and tokens[3].content and title.endswith(tokens[3].content)):
        return tokens[3].content
    return title


class _ResearchLinkRenderer(MarkdownRenderer):
    def escaped_label(self, token, state):
        return token['raw']


_RESEARCH_LINK_RENDERER = _ResearchLinkRenderer()


def _link(url, label):
    return _RESEARCH_LINK_RENDERER.link({
        'type': 'link',
        'children': [{'type': 'escaped_label', 'raw': label}],
        'attrs': {'url': url},
    }, BlockState())


def _site_name(url):
    return (urlsplit(url).hostname or 'Source').removeprefix('www.')


def _has_name(url, name):
    """Whether a website is called like an item, so that a link to it needs no title to tell what it is.

    A short name can be a part of many addresses, such as Park in parking.test, so it has to be the whole name of the site.
    """
    from nullion.evidence_alignment import publisher_key

    letters, site = (''.join(filter(str.isalnum, text.casefold())) for text in (name, _site_name(url)))
    whole = ''.join(filter(str.isalnum, (publisher_key(url) or '').partition('.')[0]))
    return bool(letters) and (letters == whole or len(letters) >= 8 and letters in site)


def render_research_source_link(url, label=None):
    """Render an exact captured destination with a concise, escaped label.

    A results page is never named like a publisher, unless the caller names it.
    """
    from nullion.search_coverage import is_results_page

    label = label or (RESEARCH_LABELS['search'] if is_results_page(url) else _site_name(url))
    return _link(url, _inline(label))


RESEARCH_LABELS = {
    "headline": "Here’s what I found",
    "missing": "Not confirmed",
    "links": "Links I couldn’t find",
    "without": "missing for",
    "details": "Details not confirmed",
    "unread": "I couldn’t read this on the website, so please check it there",
    "pending": "Still open",
    "older": "Not new, dated",
    "no_items": "I found no picks from",
    "fewer": "Found",
    "unsure": "I couldn’t confirm this on the page",
    "no_clock": "Start time not listed",
    "times": "Times not confirmed",
    "other_times": "Other times not confirmed",
    "unchecked": "not opened",
    "maybe_closed": "Not confirmed to still be open",
    "related": "Related page",
    "search": "Search results",
    "only_search": "Only seen in search results",
}


def _starts_with(value, label):
    return value[:len(label)].casefold() == label.casefold() and value[len(label):len(label) + 1] in ('', ' ')


def _row(label, value, mark=''):
    """One detail of a list: its label if it has one, its value, and a mark if the page does not settle it."""
    label, mark = label.rstrip(' :：'), f' ({mark})' if mark else ''
    if not label:
        return f'{value}{mark}'
    if _starts_with(value, label):
        # The detail begins with its own label, as in "Open tonight until 10:00 PM", or says nothing else, as in "Table for 2 at 7:30 PM".
        return f'**{value[:len(label)]}**{value[len(label):]}{mark}'
    return f'**{label}:** {value}{mark}'


def explain_mark_once(text, words=RESEARCH_LABELS['unsure']):
    """The words of the mark for an unconfirmed fact. In several places each gets a small sign, and the words stand once below the answer.

    This only changes how the mark looks. A note with its own content, such as the holiday that hours are not confirmed for, stays beside them.
    """
    # Several unconfirmed facts of one passage get one mark, not a row of the same.
    text = re.sub(rf'(?: \({re.escape(words)}\)){{2,}}', f' ({words})', text)
    # A page can use such a sign itself, and behind a name † would say that the person has died.
    sign = next((sign for sign in '‡§¶' if sign not in text), None)
    if sign is None or text.count(f' ({words})') < 2:
        return text
    return text.replace(f' ({words})', f' {sign}') + f'\n\n{sign} {words}'


def _kind_row(label, value):
    """What a page says about the kind the reader asked for, without that kind as a label. The kind alone says nothing new."""
    return '' if value.casefold() == label.casefold() else value[:1].upper() + value[1:]


def usable_headline(words):
    """The writer's headline as plain words. One with an address or a whole sentence of text is no headline."""
    text = ' '.join(str(words or '').split())
    return '' if len(text) > 90 or '://' in text or 'www.' in text.casefold() else _inline(text)


def _link_text(name):
    return re.sub(r'\\?[\[\]]', '', name)


def _short(name, width=40):
    return name if len(name) <= width else name[:width].rsplit(' ', 1)[0].rstrip(' \\|–—-·,:') + '…'


def _same_words(text):
    return ' '.join(text.split()).casefold().rstrip(' .')


def _days_stated_once(fields, hidden=()):
    """Find dates that a period or sort order repeats from the same cited cell.

    The plain field is the detail the reader asked for, so it shows the resolved
    day and the rule gets no line of its own. A clock, a place or any other word
    beside the day keeps both lines. This only changes what is displayed.
    """
    from nullion.research_dates import parse_research_date

    days, rules = {}, set()
    for field in fields:
        if (field.kind != 'fact' or not field.value or field.value in hidden or not field.value_ref or field.statement
                or field.source_day or field.included_in_listing):
            continue
        same = [rule for rule in fields if rule.source_day and rule.confirmed and not rule.occurrence
                and not rule.statement and rule.value_ref == field.value_ref and rule.source_url == field.source_url]
        if same and len({rule.source_day for rule in same}) == 1 and parse_research_date(
                field.value, reference_day=same[0].source_day, period='day') == same[0].source_day:
            days[id(field)] = same[0].source_day
            rules.update(map(id, same))
    return days, rules


def _reading_policy(captions):
    """How this answer shows dates and times. The month names are English, so other languages keep the numbers."""
    from nullion.preferences import format_calendar_date, format_readable_date, resolve_timezone, time_presentation_context

    policy = time_presentation_context()
    today = datetime.now(resolve_timezone(policy['timezone'])).date()
    return policy | {'day': (lambda day: format_calendar_date(day, policy['date_format'])) if captions
                     else lambda day: format_readable_date(day, policy['date_format'], today=today)}


def _several_days(starts, policy, most=4):
    """Every day with its own times, such as Sat, Dec 26, 12:00 PM · Sun, Dec 27, 2:00 PM. Days with the same times share them."""
    days = {}
    for start in starts:
        clocks = days.setdefault(date.fromisoformat(start[:10]), [])
        if len(start) > 10:
            clocks.append(_clock_text(datetime.fromisoformat(start), policy))
    same = {}
    for day, clocks in list(days.items())[:most]:
        same.setdefault(', '.join(clocks), []).append(policy['day'](day))
    parts = [', '.join(filter(None, (' & '.join(shown), clocks))) for clocks, shown in same.items()]
    return ' · '.join([*parts, *(['…'] if len(days) > most else [])])


def _clock_text(start, policy):
    from nullion.preferences import format_clock_time

    return (format_clock_time(start.hour, start.minute, time_format=policy['time_format'])
            + (f' {start.tzname()}' if start.tzinfo else ''))


def _schedule_parts(field, policy):
    """(day, clock times) of canonical starts in venue time. A listed interval names its first and last day and has no day of its own."""
    if not field.value or not field.confirmed:
        return None, field.value
    if len({start[:10] for start in (field.occurrence, *field.additional_starts) if start}) > 1:
        return None, _several_days((field.occurrence, *field.additional_starts), policy)
    if field.listed_interval:
        return None, ' – '.join(policy['day'](date.fromisoformat(day)) for day in field.value.split(' – '))
    if field.source_day and (field.day_only or field.schedule_note and field.note_has_time):
        return field.source_day, ''
    if len(field.value) == 10:
        return (field.source_day, '') if field.source_day and field.value == field.source_day.isoformat() else (None, field.value)
    try:
        starts = ([datetime.fromisoformat(t) for t in (field.occurrence, *field.additional_starts)]
                  if field.additional_starts else [datetime.fromisoformat(field.value)])
    except ValueError:
        return None, field.value
    return starts[0].date(), ', '.join(_clock_text(start, policy) for start in starts)


def _schedule_text(field, policy, copy, shared_day=None):
    """The day, the start and what the page adds. A day that stands above the whole list is not repeated."""
    day, clocks = _schedule_parts(field, policy)
    start = ', '.join(part for part in (policy['day'](day) if day and day != shared_day else '', clocks) if part)
    if field.schedule_note:
        return ' · '.join(part for part in (start, field.schedule_note) if part)
    if field.note_unsure:
        return ' · '.join(part for part in (start, copy['other_times' if clocks else 'times']) if part)
    return ' · '.join(part for part in (start, copy['no_clock']) if part) if _without_clock(field) else start


def _without_clock(field):
    """A scheduled start whose page gives the day but no time."""
    return bool(field.confirmed and not field.schedule_note and not field.note_unsure and not field.day_only and field.source_day
                and field.occurrence == field.source_day.isoformat())


def _shared_days(items, policy):
    """{label: day} for every date that all items of a list give alike. It then stands above the list, once."""
    if len(items) < 2:
        return {}
    given = []
    for item in items:
        _, rules = _days_stated_once(item.fields, hidden={item.title, item.listing_excerpt})
        days = {}
        for field in item.fields:
            shown = field.source_day and field.confirmed and not (field.statement or field.included_in_listing or id(field) in rules)
            days.setdefault(field.label, []).append(_schedule_parts(field, policy)[0] if shown else None)
        given.append({label: found[0] for label, found in days.items() if len(found) == 1 and found[0]})
    return {label: day for label, day in given[0].items() if all(days.get(label) == day for days in given)}


def retained_capture_findings(result, outcomes):
    """Render a bounded excerpt of answered records, not a completed parent outcome."""
    from more_itertools import constrained_batches
    from nullion.request_outcomes import interrupted_source_groups, literal_research_excerpt
    from nullion.source_observation_contract import SOURCE_ANSWER_MAX_DETAIL_CHARS

    def literal(value):
        return _inline(literal_research_excerpt(redact_text(value)))

    findings = []
    for title, values, url in interrupted_source_groups(result, outcomes):
        heading = literal(title)
        budget = SOURCE_ANSWER_MAX_DETAIL_CHARS - len(heading) - 3
        details = dict.fromkeys(text for value in values if (text := literal(value)) and len(text) + 3 <= budget)
        if not heading or not details:
            continue
        shown = next(constrained_batches(details, budget, get_len=lambda text: len(text) + 3))
        detail = ' · '.join(shown) + (' …' if len(shown) < len(details) else '')
        findings.append(f'**{heading}**\n{detail}\n{render_research_source_link(url)}')
        if len(findings) == 3:
            break
    if findings:
        findings[0] = "Source excerpts · I couldn’t verify all your requirements.\n\n" + findings[0]
    return findings


def research_read_limits(checkpoint, results, *, control_review=None):
    """Describe unresolved browser attempts using their own runtime receipts."""
    from http.client import responses
    from nullion.workflow_recovery import reviewed_control_snapshot, unconfirmed_control_refresh, unresolved_research_reads
    from nullion.source_observation_contract import (
        captured_blocker_observations, current_blocker_control, current_blocker_text, pending_worker_controls,
    )

    if control := unconfirmed_control_refresh(results, control_review):
        from nullion.search_coverage import public_source_url

        page = public_source_url(control.output.get("page_url"))
        site = page.hostname if page else "the site"
        return (f"I reached {site}, but I couldn’t confirm the expected page update after the last action. "
                "I checked the page again and couldn’t verify the results.")
    if control := reviewed_control_snapshot(results, control_review):
        from nullion.search_coverage import public_source_url

        page = public_source_url(control.output.get("page_url"))
        site = page.hostname if page else "the site"
        return f"I reached the controls on {site}, but couldn’t verify results from the page I captured."
    attempts = tuple(unresolved_research_reads(checkpoint, results))
    if not attempts:
        return ''
    if getattr(checkpoint, "issues", {}).get(attempts[0].invocation_id, {}).get("inspection_required"):
        if attempts[0].output.get("option_activated") is False:
            return "I reached the form, but couldn’t select a matching option. I couldn’t verify the results."
        return "I reached the form, but couldn’t confirm its current value. I stopped before repeating the action."
    if attempts and attempts[0].tool_name == "code_mode":
        return "I couldn’t inspect the saved evidence needed to verify the results."
    task = next((row for row in attempts if row.tool_name == 'browser_run_task' and isinstance(row.output, dict)
                 and not row.output.get('pages')), None)
    if task and task.output.get('reason') == 'browser_interaction_source_not_observed':
        return 'I couldn’t start the interactive search because the browser had not yet verified the entry page.'
    if task:
        from nullion.search_coverage import public_source_url

        page = public_source_url(task.output.get('page_url'))
        site = page.hostname if page else 'the site'
        reason = task.output.get('failure_reason')
        performance = task.output.get('performance')
        if (reason == 'browser_interaction_interrupted' and isinstance(performance, dict)
                and performance.get('unconfirmed_dispatches')):
            return (f'I tried to use a control on {site}, but the browser didn’t confirm whether it worked. '
                    'I stopped to avoid repeating the action.')
        notes = {
            'browser_busy': 'The browser was still in use when the wait ended. I couldn’t start the interactive check.',
            'browser_connection_unavailable': 'I couldn’t connect to the browser to start the interactive check.',
            'browser_navigation_failed': 'The browser could not open the requested page. I couldn’t verify the results.',
            'browser_capture_failed': 'The browser couldn’t read the current page controls. I couldn’t verify the results.',
            'browser_interaction_interrupted': f'The interaction on {site} stopped before I could verify the result.',
            'source_timeout': 'The interactive check timed out before I could verify the results.',
            'source_empty': f'I opened {site}, but the page returned no readable text or controls.',
        }
        if isinstance(reason, str) and reason in notes:
            return notes[reason]
        if task.status == 'completed' and not task.error and task.output.get('executed') is not False:
            audit = task.output.get('execution_audit')
            actions = audit.get('action_names') if isinstance(audit, dict) else None
            if pending_worker_controls(task.output):
                return f'I reached {site}, but the browser session ended before I could finish the form and verify results.'
            blockers = tuple(captured_blocker_observations(task.output))
            from nullion.request_outcomes import ground_research_links

            def captured_label(row):
                label = ground_research_links(row['value'].strip(), (), lambda _: False)
                lines = [line.strip() for line in label.splitlines() if 0 < len(line.strip()) <= 180]
                if not lines:
                    return None
                if len(label) > 180:
                    from more_itertools import constrained_batches

                    tail = next(constrained_batches(reversed(lines[1:]), 180, get_len=lambda s: len(s) + 1,
                                                    strict=False), ())
                    return ' … '.join(map(_inline, dict.fromkeys((lines[0], *reversed(tail)))))
                return _inline(label)

            available = None
            for row, source in blockers:
                control = current_blocker_control(task.output, row, source)
                if not control:
                    continue
                if control.get('disabled') is True:
                    state = 'control was disabled'
                elif control.get('tag') in ('INPUT', 'TEXTAREA') and control.get('value') == '':
                    state = 'field was empty'
                elif control.get('tag') == 'BUTTON' and control.get('disabled') is False:
                    available = available or captured_label(row)
                    continue
                else:
                    continue
                if label := captured_label(row):
                    return f'On {site}, the “{label}” {state}. I couldn’t verify results.'
            unchanged = reason == 'same_action_on_unchanged_page'
            if blockers or unchanged:
                clicked = isinstance(actions, (tuple, list)) and 'click' in actions
                # A single observation may span a heading, applied values and
                # an error. Preserve distinct messages from the current capture.
                details = dict.fromkeys(label for row, source in blockers
                    if current_blocker_text(task.output, row, source)
                    and (label := captured_label(row)))
                lead = (f'I reached the “{available}” button on {site}, but couldn’t verify results.'
                        if available else f'I couldn’t verify results on {site}.')
                if unchanged:
                    lead = f'The last action on {site} left the page unchanged. I stopped before repeating it and couldn’t verify results.'
                if details:
                    from more_itertools import constrained_batches

                    batch = next(constrained_batches(details, 600, strict=False))
                    return f'{lead} The page showed:\n' + '\n'.join(
                        f'“{detail}”' for detail in batch)
                if available or unchanged:
                    return lead
                step = ' after following a link or control' if clicked else ''
                return f'I reached {site}{step}, but the page did not show results I could verify.'
            if (not page and not task.output.get('observations') and task.output.get('steps') == 0
                    and actions == []):
                return 'The browser returned no page before the first interactive step. I couldn’t verify live results.'
    # A later result for the same public query supersedes a failed engine,
    # without hiding unrelated failures in either batch.
    from nullion.search_coverage import browser_search_hits, web_search_term
    from nullion.request_outcomes import _reused_observation

    answered = {}
    positions = {}
    for position, row in enumerate(results):
        if row.tool_name == "request_tool_scope" and row.status == "completed":
            answered.clear()
            positions.clear()
        if row.tool_name != "browser_read_pages" or not isinstance(row.output, dict):
            continue
        positions[row.invocation_id] = position
        if row.status == "completed" and not row.error and not _reused_observation(row):
            for hit in browser_search_hits(row.output):
                if query := web_search_term(hit["source_page_url"]):
                    answered[query] = position
    limits = {}
    for result in attempts:
        output = result.output if isinstance(result.output, dict) else {}
        for page in output.get('pages') or ():
            if not isinstance(page, dict) or page.get('status') != 'failed':
                continue
            if (answered and result.invocation_id in positions
                    and (query := web_search_term(page.get('requested_url')))
                    and answered.get(query, -1) > positions[result.invocation_id]):
                continue
            code = page.get('status_code')
            if isinstance(code, int) and 400 <= code < 600:
                label = responses.get(code, '')
                limits[f'HTTP {code} {label}'.rstrip()] = None
            elif page.get('failure_reason') == 'browser_busy':
                limits['a wait for browser access that timed out'] = None
            elif page.get('failure_reason') == 'source_empty':
                limits['a page with no readable content'] = None
            elif page.get('failure_reason') == 'source_timeout':
                limits['a page timeout'] = None
            elif page.get('failure_reason') == 'source_error':
                limits['a page that could not be read'] = None
    if limits:
        from nullion.workflow_recovery import later_form_progress

        if later_form_progress(results, attempts):
            return ('I reached the form and verified the field value, but couldn’t confirm the results. '
                    'An earlier page read returned ' + ', '.join(limits) + '.')
        return 'I encountered ' + ', '.join(limits) + '.'
    return ''


def render_research_items(items: tuple[ResearchItem, ...], *,
                          listing: "ResearchListingExcerpt | None" = None,
                          unavailable_links: tuple[str, ...] = (),
                          unavailable_details: tuple[str, ...] = (),
                          partial_gaps: tuple[tuple[str, int, int], ...] = (),
                          empty_sources: tuple[str, ...] = (),
                          fewer_than_asked: tuple[tuple[int, int], ...] = (),
                          missing_subjects: tuple[tuple[str, tuple[str, ...]], ...] = (),
                          unanswered: tuple[str, ...] = (), captions=None, headline: str | None = None,
                          page_titles=None, unread_details: tuple[str, ...] = (), visited_page='') -> str:
    """Lay out the items. `headline` is None where the message has a title already, and '' for the plain one.

    `unread_details` are those of the `unavailable_details` that a visit to a website did not show either, and `visited_page` is where it ended.
    """
    from collections import Counter

    copy = RESEARCH_LABELS | {key: _inline(text) for key, text in (captions or {}).items()
                              if key in RESEARCH_LABELS and isinstance(text, str) and text.strip()}

    from nullion.evidence_alignment import displayed_quote_span, title_key

    from nullion.page_answer import _shown_days
    from nullion.search_coverage import is_results_page

    # A results page led to the sources, so it is never shown as one. An item known from nowhere else says so.
    # A query parameter on a bound item page does not make it a search page.
    item_pages = {item.direct_page for item in items if item.direct_page}
    searches = {url for item in items
        for url in (item.source_url, item.listed_url, *item.related_links,
                    *(f.source_url for f in item.fields),
                    *(f.value for f in item.fields if f.kind == "source_link"))
        if url and url not in item_pages and is_results_page(url)}

    def source_link(url, labels=()):
        return _link(url, ' / '.join(labels)) if labels else render_research_source_link(url, _site_name(url))

    def with_page_title(url, name):
        title = ((page_titles or {}).get(url) or '').strip()
        return name if title.casefold().removeprefix('www.') in ('', name) else f'{_link_text(_inline(_short(title, 60)))} · {name}'

    policy = _reading_policy(captions) if any(field.occurrence or field.source_day for item in items for field in item.fields) or any(
        item.older_date for item in items) else None
    shared_days = _shared_days(items, policy) if policy and not listing else {}
    # When no page gives a time, that stands beside the shared day, once.
    without_clock = {label for label in shared_days
                     if all(_without_clock(field) for item in items for field in item.fields if field.label == label)}
    sections = []
    leads = []
    frequency = Counter(item.source_url for item in items if item.cite_origin)
    headings = _item_headings(items)
    titles = Counter(headings)
    # A source stands once below the list only when every item comes from it.
    # Otherwise each item keeps its own link, so no list of names is needed.
    inline_sources = {item.source_url for item, heading in zip(items, headings, strict=True)
                      if titles[heading] > 1 or any(
        f.kind == 'source_link' and f.value == item.source_url and f.link_authority in ('publisher', 'item_page')
        for f in item.fields)}
    shared_sources, item_page_sites = {}, set()
    # One bound passage can support shared prose. A repeated literal value
    # belongs beside its own record, even if both records cite the same page.
    def shared_passage(item, field):
        # Hours that a holiday leaves open stand beside their own place.
        if field.kind == 'fact' and field.statement_ref and field.statement and field.statement != field.value and not field.special_day:
            return (field.statement_ref, field.statement, field.confirmed, bool(item.unconfirmed_eligibility))

    owners = {}
    if len(items) > 1:
        for item, heading in zip(items, headings, strict=True):
            for field in item.fields:
                if key := shared_passage(item, field):
                    owners.setdefault(key, {})[heading] = field.source_url or item.source_url
    shared_statements = {key: names for key, names in owners.items()
                         if len(names) == len(items) and all(titles[name] == 1 for name in names)}

    def open_names(field):
        """The names under which the lists of open details know a detail that its page leaves unsettled."""
        if field.kind != 'fact' or field.value is not None or not field.statement or field.ordering_year:
            return ()
        return (field.label, f'{field.label} ({field.special_day})') if field.special_day else (field.label,)

    shared_labels = {}
    for item in items:
        for field in item.fields:
            if open_names(field) and (key := shared_passage(item, field)) in shared_statements:
                shared_labels.setdefault(key, {})[field.label] = None
    shared_names = {name for labels in shared_labels.values() for name in labels}

    # A mark that would stand in every item is one line below the list.
    def labels_with_a_mark(item):
        return {field.label for field in item.fields if field.unclear or field.kind != 'source_link' and field.value is None
                and field.statement and not field.special_day and not field.ordering_year}

    unsure_everywhere = [label for label in dict.fromkeys(field.label for field in items[0].fields)
                         if label not in shared_names and all(label in labels_with_a_mark(item) for item in items)] if len(items) > 1 else []

    # So is the page that such a detail comes from in every item.
    marked_pages = [{field.source_url for field in item.fields if field.label in unsure_everywhere and field.source_url} for item in items]
    shared_pages = set.intersection(*marked_pages) - {item.source_url for item in items} - searches if unsure_everywhere else set()

    laid_out = []
    for item, heading in zip(items, headings, strict=True):
        # The open details that a row of this item names. Only the built rows decide that.
        named = set(shared_names)
        source_labels = {item.source_url: {}} if item.cite_origin and item.source_url not in searches else {}
        if source_labels and item.publisher_site_name:
            host = (urlsplit(item.source_url).hostname or '').removeprefix('www.')
            site = _inline(item.publisher_site_name)
            label = f'{site} · {host}' if host and site.casefold() != host.casefold() else host or site
            source_labels[item.source_url][label] = None
        for field in item.fields:
            if (field.kind == 'source_link' and field.value and field.value not in searches
                    and (field.value == item.source_url or not field.included_in_listing or field.statement)):
                labels = source_labels.setdefault(field.value, {})
                # A requested label is not evidence of who owns a page.
                # The main link identifies its host unless the publisher is known.
                if field.link_authority == 'supporting_source' or (
                        field.value == item.source_url and (item.source_is_supporting or field.link_authority == 'item_page')):
                    continue
                labels[_inline(field.label)] = None
        # An item's own page comes first. A detail such as its price can stand on the page of another item.
        # Beside an opened page of the item, `listed_url` is its official website.
        own_page = item.direct_page or (item.listed_url if item.source_is_supporting else None)
        source_labels = dict(sorted(source_labels.items(), key=lambda entry: entry[0] != own_page))
        # The list that led to the item's own page on that site needs no link of its own, unless all items come from it
        # or a planned link is that list.
        own_beside_list = (item.listed_url and item.direct_page != item.source_url and _site_name(item.listed_url) == _site_name(item.source_url)
                           and urldefrag(item.listed_url).url != urldefrag(item.source_url).url
                           and not any(field.kind == 'source_link' and field.value == item.source_url for field in item.fields))
        below = (item.source_url in source_labels and len(items) > 1 and item.source_url not in inline_sources
                 and (frequency[item.source_url] == len(items) or own_beside_list))
        # Two pages of one site would look like the same link twice, so the later ones are numbered.
        links, names = [], Counter()

        def numbered(name):
            names[name] += 1
            return name if names[name] == 1 else f'{name} {names[name]}'

        found_nothing = not item.listing_excerpt and not any(field.value or field.statement or field.unclear for field in item.fields)
        for url, labels in source_labels.items():
            name = ' / '.join(labels) or _site_name(url)
            if found_nothing and title_key(item.title) not in title_key((page_titles or {}).get(url) or '') and not _has_name(url, item.title):
                name = with_page_title(url, name)  # Only its name stands there, so the link must not look like its own page.
            if below and url == item.source_url:
                if frequency[url] == len(items):
                    shared_sources.setdefault(url, (name, not labels))
            else:
                alike = any(field.named_alike and field.value == url for field in item.fields)
                links.append(source_link(url, (numbered(name),)) + (f' ({copy["unsure"]})' if alike else ''))
        # Rows stand in the order of the plan, so an open answer is not left below its reasons.
        ordered_rows = []
        order = {id(field): index for index, field in enumerate(item.fields)}
        facts, paragraphs, excerpts = [], [], {}
        exact_facts = {}
        stated_days, stated_rules = _days_stated_once(item.fields, hidden={item.title, item.listing_excerpt})
        # Several fields can repeat a complete detail in a longer sentence.
        # Keep each source and every independent or uncertain claim.
        statements = {(field.statement, field.source_url or item.source_url) for field in item.fields
                      if field.kind == 'fact' and field.confirmed and field.statement}
        repeated = {(short, url) for short, url in statements
                    if any(owner == url and len(long) > len(short) and short in long
                           and displayed_quote_span(long, short) is not None for long, owner in statements)}
        partial_excerpts = {(field.value, field.source_url or item.source_url)
                            for field in item.fields if field.value is not None and not field.statement}
        cited = {*source_labels, *searches}
        # The pages behind the details close the item, so its links stand in one place.
        supporting = []
        if item.listing_excerpt:
            facts.append(_row('From the listing', _inline(item.listing_excerpt)))
        for field in item.fields:
            if (id(field) in stated_rules or field.included_in_listing and not field.statement
                    or shared_passage(item, field) in shared_statements
                    or field.confirmed and (field.statement, field.source_url or item.source_url) in repeated
                    or (field.kind == 'fact' and field.source_url in (None, item.source_url)
                        and (field.statement or field.value) in (item.title, item.listing_excerpt))):
                continue
            label = _inline(field.label)
            excerpt = (field.statement, field.source_url or item.source_url)
            unsettled = field.kind != 'source_link' and field.value is None and field.statement
            if unsettled and excerpt in partial_excerpts:
                # The same passage already has a row, which takes this label too. Beside a confirmed value it has none.
                if excerpt in excerpts:
                    excerpts[excerpt].append(field)
                continue
            if field.kind != 'source_link' and (field.value is not None or field.statement):
                if field.source_url and field.source_url not in cited:
                    supporting.append(field.source_url)
                    cited.add(field.source_url)
                if field.statement:
                    if field.value is None:
                        partial_excerpts.add(excerpt)
                        excerpts[excerpt] = [field]
                    else:
                        paragraph = _inline(field.statement) + (f' ({copy["unsure"]})' if field.rests_on_open else '')
                        if paragraph not in paragraphs:
                            paragraphs.append(paragraph)
                else:
                    # Multiple fields can cite the same literal passage.
                    display = field.value
                    position = order[id(field)]
                    if id(field) in stated_days:
                        field = replace(field, value=stated_days[id(field)].isoformat(), source_day=stated_days[id(field)])
                    if field.occurrence or field.source_day:
                        display = _schedule_text(field, policy, copy, shared_days.get(field.label))
                        if not display or field.label in without_clock:
                            continue
                        if field.note_unsure and field.schedule_note:
                            display += f' ({copy["unsure"]})'
                    key = (display, field.source_url or item.source_url)
                    labels, _ = exact_facts.setdefault(key, ({}, position))
                    labels[label] = field.requested_kind
        for field in item.fields:
            for text, url in field.unclear:
                ordered_rows.append((order[id(field)], _row(_inline(field.label), _inline(without_full_stop(text)),
                                                            '' if field.label in unsure_everywhere else copy['unsure'])))
                if url not in cited:
                    supporting.append(url)
                    cited.add(url)
        if item.older_date:
            day = date.fromisoformat(item.older_date) if len(item.older_date) == 10 else None
            facts.append(_row(copy['older'], policy['day'](day) if day else item.older_date))
        for (value, _), (labels, position) in exact_facts.items():
            # A detail with a label of its own does not need the requested kind as a second one.
            named_by = [label for label, kind in labels.items() if not kind]
            if named_by:
                ordered_rows.append((position, _row(' / '.join(named_by), _inline(value))))
            elif row := _kind_row(next(iter(labels)), _inline(value)):
                ordered_rows.append((position, row))
        # Passages of one page can repeat each other. The longest one says it all, under every label and with every link.
        rows, shown = [], []
        for (text, url), stated in excerpts.items():
            for dated in (True, False):
                if group := [entry for entry in stated if bool(entry.ordering_year) is dated]:
                    rows.append((text, url, dated, group))
        for text, url, dated, group in sorted(rows, key=lambda row: -len(_same_words(row[0]))):
            words = _same_words(text)
            holder = next((row for row in shown if row[1:3] == (url, dated) and words in _same_words(row[0])), None)
            if holder:
                holder[3].extend(group)
            else:
                shown.append((text, url, dated, list(group)))
        for _, _, _, group in shown:
            group.sort(key=lambda entry: order[id(entry)])
        for text, _, dated, group in shown:
            marks = dict.fromkeys(f'{copy["missing"]}: {_inline(field.special_day)}' if field.special_day else copy['unsure']
                                  for field in group if field.special_day or field.label not in unsure_everywhere) if not dated else ()
            ordered_rows.append((order[id(group[0])], _row(
                ' / '.join(dict.fromkeys(_inline(field.label) for field in group)),
                _inline(without_full_stop(text)), '; '.join(marks))))
            named.update(name for field in group for name in open_names(field))
        facts.extend(row for _, row in sorted(ordered_rows, key=lambda entry: entry[0]))
        has_direct_page = item.direct_page in cited
        # A link to a part of the source page is the same page.
        shows_listed = (item.listed_url and item.listed_url not in cited and not has_direct_page
                        and urldefrag(item.listed_url).url != urldefrag(item.source_url).url)
        if len(items) > 1:
            # In a list one link of a site is enough. What is unsure keeps the page that it stands on.
            sites = {_site_name(url) for url in source_labels if not (below and url == item.source_url)}
            # The item's own page is also the one link of its site when nobody opened it. The page of that site which
            # proves a detail can be about another item, and would look like a link to this one.
            if shows_listed:
                sites.add(_site_name(item.listed_url))
            unsure = {url for field in item.fields for _, url in field.unclear}
            unsure.update(field.source_url for field in item.fields if field.kind != 'source_link' and field.value is None and field.statement)
            # The item's own page speaks for its site, also when a detail named another page of it first.
            supporting.sort(key=lambda url: url != item.listed_url)
            supporting = [url for url in supporting if url in unsure or not (
                _site_name(url) in sites or sites.add(_site_name(url)))]
            supporting = [url for url in supporting if url not in shared_pages]
        if shows_listed:
            # Beside another page of the same site, the name tells which link is the item's own page.
            site = _site_name(item.listed_url)
            shares = names[site] or site in map(_site_name, supporting) or (
                below and frequency[item.source_url] == len(items) and site == _site_name(item.source_url))
            item_page_sites.add(site)
            links.insert(0 if item.listed_url == own_page else len(links), source_link(item.listed_url, (numbered(f'{_link_text(_short(heading))} · {site}' if shares else site),))
                         + ('' if item.listed_url_opened else f' ({copy["unchecked"]})'))
            cited.add(item.listed_url)
        links.extend(source_link(url, (numbered(_site_name(url)),)) for url in supporting)
        # What only a search engine's results page says would otherwise stand there without any source.
        only_seen_there = any(
            shown and url in searches for field in item.fields if field.kind != 'source_link' and not field.included_in_listing
            for url, shown in ((field.source_url, field.value is not None or field.statement), *((url, True) for _, url in field.unclear)))
        # A related page proves nothing here, so it is only shown where the item has no other link.
        links.extend(source_link(url, (copy["related"],)) for url in dict.fromkeys(item.related_links)
                     if url not in cited and not (links and len(items) > 1))
        if only_seen_there and not links:
            links.append(copy['only_search'])
        laid_out.append((item, heading, facts, paragraphs, links, named))

    # The lists of open details name what some item leaves open without a row that says so.
    def said_beside_each_item(label):
        return any(label in named for *_, named in laid_out) and all(
            label in named or any(field.label == label and field.confirmed for field in item.fields)
            for item, *_, named in laid_out)

    lead_eligibility = [set(item.unconfirmed_eligibility) for item in items if item.unconfirmed_eligibility]
    common_gaps = set.intersection(*lead_eligibility) if len(lead_eligibility) == len(items) > 1 else set()
    ordered_common_gaps = dict.fromkeys(label for item in items for label in item.unconfirmed_eligibility
                                        if label in common_gaps and not all(label in named for *_, named in laid_out))
    for item, heading, facts, paragraphs, links, named in laid_out:
        open_details = [_inline(label) for label in item.open_details if label not in item.unconfirmed_eligibility and label not in named and not any(
            field.label == label and (field.value is not None or field.statement) for field in item.fields)]
        # A detail that every item lacks is said once below the list.
        refused = dict.fromkeys(field.label for field in item.fields if field.refused
                                and field.label not in (*ordered_common_gaps, *unavailable_details)
                                and field.label not in named and field.label not in (*item.unconfirmed_eligibility, *item.open_details))
        named.update(refused)
        open_details += map(_inline, refused)
        if not facts and not paragraphs and not item.unconfirmed_eligibility and not open_details:
            sections.append(ReplySection(heading=heading, lines=(' · '.join(links),) if links else ()))
            continue
        # Authored statements are prose. The details are a list below them, and the links close it.
        individual_gaps = [_inline(label) for label in item.unconfirmed_eligibility
                           if label not in ordered_common_gaps and label not in named] + open_details
        if individual_gaps:
            facts.append(_row(copy['missing'], ' · '.join(individual_gaps)))
        target = leads if item.unconfirmed_eligibility else sections
        target.append(ReplySection(heading=heading, lines=(' '.join(paragraphs),) if paragraphs else (),
                                   items=tuple(facts), unordered=True, closing=' · '.join(links)))
    sections.extend(leads)
    if sections:
        sections.extend(ReplySection(heading=_inline(name), items=(_row(copy['missing'], ' · '.join(map(_inline, labels))),), unordered=True)
                        for name, labels in missing_subjects)
    summary = []
    for label, day in shared_days.items():
        # The headline can give that day already. With any further number it can name more days.
        if (label not in without_clock and set(map(int, re.findall(r'\d+', headline or ''))) <= {day.year, day.month, day.day}
                and {(year or day.year, month, number) for year, month, number, _ in _shown_days(headline or '')}
                == {(day.year, day.month, day.day)}):
            continue
        summary.append(_row(_inline(label), ' · '.join((policy['day'](day), *((copy['no_clock'],) if label in without_clock else ())))))
    if ordered_common_gaps:
        summary.append(_row(copy['missing'], ' · '.join(map(_inline, ordered_common_gaps))))
    if listing:
        sections.append(_research_listing_section(listing, include_source=all(
            item.source_url != listing.source_url for item in items)))
    if not sections:
        return ''
    notes = []
    for url in sorted(shared_pages - set(shared_sources)):
        shared_sources[url] = (_site_name(url), True)
    for url, (name, bare) in shared_sources.items():
        # Beside links to the items' own pages on that site, the list they came from goes by its title.
        if bare and name in item_page_sites:
            name = with_page_title(url, name)
        notes.append(source_link(url, (name,)))
    for key, names in shared_statements.items():
        _, statement, confirmed, _ = key
        citation = ''.join(' ' + source_link(url) for url in dict.fromkeys(names.values())
                           if url not in frequency and url not in searches)
        text, mark = _inline(statement) + citation, '' if confirmed else copy['unsure']
        notes.append(_row(' / '.join(map(_inline, shared_labels[key])), text, mark) if key in shared_labels
                     else text + (f' ({mark})' if mark else ''))
    def lacking(label, count, total):
        """Name the items that lack a detail, up to three. Otherwise give their number, as when it applies to only some items."""
        names = [heading for item, heading, *_, named in laid_out if label not in named
                 and (label in item.open_details or any(field.label == label for field in item.fields))
                 and not any(field.label == label and field.confirmed for field in item.fields)]
        return f'{copy["without"]} ' + (' · '.join(names) if len(names) == count <= 3 else f'{count}/{total}')

    link_labels = {field.label for item in items for field in item.fields if field.kind == 'source_link'}
    gaps = {caption: partly for caption, wanted in (('missing', False), ('links', True))
            if (partly := [f'{_inline(label)} ({lacking(label, count, total)})' for label, count, total in partial_gaps
                           if not said_beside_each_item(label) and (label in link_labels) is wanted])}
    missing = [label for label in dict.fromkeys((*unavailable_links, *unavailable_details)) if not said_beside_each_item(label)]
    if unread := [label for label in missing if label in unread_details]:
        notes.append(_row(copy['unread'], ' · '.join((*map(_inline, unread), source_link(visited_page)))))
    if missing := [label for label in missing if label not in unread]:
        # One line names all details that are missing, for every item or for some.
        joined = gaps.pop('missing', []) if any(label in unavailable_details for label in missing) else []
        caption = 'missing' if joined or unavailable_links and unavailable_details else 'links' if unavailable_links else 'details'
        notes.append(_row(copy[caption], ' · '.join((*map(_inline, missing), *joined))))
    notes.extend(_row(copy[caption], ' · '.join(partly)) for caption, partly in gaps.items())
    if unsure_everywhere:
        notes.append(_row(copy['unsure'], ' · '.join(map(_inline, unsure_everywhere))))
    # One line for the whole list, however many places it is about.
    if closed := [heading for item, heading, *_ in laid_out if item.maybe_closed]:
        notes.append(_row(copy['maybe_closed'], ' · '.join(closed)) if len(closed) < len(laid_out) else copy['maybe_closed'])
    notes.extend(_row(copy['fewer'], f'{shown}/{asked}') for shown, asked in fewer_than_asked)
    if empty_sources:
        notes.append(_row(copy['no_items'], ' · '.join(map(_inline, empty_sources))))
    notes.extend(_row(copy['pending'], _inline(description)) for description in unanswered)
    if notes:
        sections.append(ReplySection(lines=tuple(notes)))
    title = '' if headline is None or not (items or listing) else usable_headline(headline) or copy['headline']
    return explain_mark_once(render_user_message(UserMessage(kind='research', title=title, summary='\n\n'.join(summary), sections=tuple(sections))), copy['unsure'])


@dataclass(frozen=True)
class ResearchListingExcerpt:
    source_url: str
    columns: tuple[str, ...]
    rows: tuple[tuple[str, ...], ...]
    linked_rows: tuple[tuple[tuple[str, ...], str], ...] = ()
    source_title: str = ''


def _linked_listing_rows(rows):
    return tuple(' — '.join(filter(None, (_link(url, _inline(lines[0])), ' · '.join(_inline(line) for line in lines[1:]))))
                 for lines, url in rows)


def render_unchecked_links(rows) -> str:
    """Links for a reply that has no answer. It says that nobody read them."""
    return render_user_message(UserMessage(kind='research', title='', summary=(
        'I couldn’t finish an answer. These results came up, but I haven’t checked them.'),
        sections=(ReplySection(items=_linked_listing_rows(rows)),)))


def _research_listing_section(excerpt: ResearchListingExcerpt, *, include_source: bool) -> ReplySection:
    rows = tuple(' · '.join(_inline(f'{header}: {cell}') if header else _inline(cell)
        for header, cell in zip(excerpt.columns, row, strict=True) if cell) for row in excerpt.rows)
    linked_rows = _linked_listing_rows(excerpt.linked_rows)
    source = (_link(excerpt.source_url, _inline(excerpt.source_title)) if excerpt.source_title
              else render_research_source_link(excerpt.source_url))
    return ReplySection(heading='From the captured listing', items=(*rows, *linked_rows),
                        paragraphs=(source,) if include_source else ())
