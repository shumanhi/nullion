"""Render vetted research items into the common user-message contract."""
from dataclasses import dataclass
from datetime import date, datetime
from html import unescape
import re
from urllib.parse import urlsplit

from mistune.core import BlockState
from mistune.renderers.markdown import MarkdownRenderer

from nullion.artifacts import literal_attachment_text
from nullion.chat_text import ReplySection, UserMessage, render_user_message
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
    section_title: str | None = None
    section_key: tuple | None = None
    date_unconfirmed: bool = False
    source_day: date | None = None
    # Canonical local start of a confirmed scheduled occurrence, independent of its display.
    occurrence: str | None = None
    additional_starts: tuple[str, ...] = ()
    # Lower precision than a source day. Used only for ordering, never eligibility.
    ordering_year: int | None = None
    year_missing: bool = False
    listed_interval: bool = False
    day_only: bool = False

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
    unconfirmed_eligibility: tuple[str, ...] = ()
    publisher_site_name: str | None = None
    source_is_supporting: bool = False

    @property
    def starts(self):
        return tuple(t for f in self.fields if f.occurrence for t in (f.occurrence, *f.additional_starts))

    @property
    def direct_page(self):
        return next((field.value for field in self.fields
                     if field.kind == 'source_link' and field.link_authority == 'item_page'
                     and field.confirmed and field.value == field.source_url), None)

    @property
    def cite_origin(self):
        """Keep the discovery page when it still contributes to this item."""
        if not self.source_is_supporting or self.listing_excerpt or self.direct_page in (None, self.source_url):
            return True
        return any((field.source_url or self.source_url) == self.source_url
                   for field in self.fields if field.value or field.statement)


def _inline(value):
    return re.sub(r'([\\*_`\[\]<>|])', r'\\\1', ' '.join(redact_text(value).split()))


def _item_heading(item):
    """Keep browser metadata in the citation, leaving the captured name intact."""
    title = unescape(_listing_heading(item.title) if item.listed_url else item.title).strip()
    prefix, separator, name = title.partition(': ')
    if separator and name.strip():
        host = (urlsplit(item.source_url).hostname or '').removeprefix('www.')
        if host and prefix.casefold().removeprefix('www.') == host:
            title = name.strip()
    return _inline(title)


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


def render_research_source_link(url, label=None):
    """Render an exact captured destination with a concise, escaped label."""
    if not label:
        host = urlsplit(url).hostname or 'Source'
        label = host.removeprefix("www.")
    return _link(url, _inline(literal_attachment_text(label)))


RESEARCH_LABELS = {
    "missing": "Not confirmed",
    "links": "Links I couldn’t find",
    "details": "Details not confirmed",
    "pending": "Still open",
    "excerpt": "Source detail",
    "year_note": "† The schedule lists the day without a year.",
    "no_clock": "Start time not listed",
    "listed": "Link from the listing",
    "unchecked": "destination unchecked",
    "related": "Related page",
    "supporting": "Supporting source",
}


def _display_schedule(field, policy):
    """Format canonical starts in venue time. Keep quoted intervals intact."""
    from nullion.preferences import format_calendar_date, format_clock_time

    if not field.value or not field.confirmed:
        return field.value
    if field.day_only and field.source_day:
        return format_calendar_date(field.source_day, policy['date_format'])
    if len(field.value) == 10:
        return (format_calendar_date(field.source_day, policy['date_format'])
                if field.source_day and field.value == field.source_day.isoformat() else field.value)
    if field.listed_interval:
        return field.value
    try:
        starts = ([datetime.fromisoformat(t) for t in (field.occurrence, *field.additional_starts)]
                  if field.additional_starts else [datetime.fromisoformat(field.value)])
    except ValueError:
        return field.value
    if any(t.date() != starts[0].date() for t in starts):
        return field.value
    clocks = [format_clock_time(t.hour, t.minute, time_format=policy['time_format'])
              + (f' {t.tzname()}' if t.tzinfo else '') for t in starts]
    return ', '.join([format_calendar_date(starts[0], policy['date_format']), *clocks])


def render_research_items(items: tuple[ResearchItem, ...], *,
                          listing: "ResearchListingExcerpt | None" = None,
                          unavailable_links: tuple[str, ...] = (),
                          unavailable_details: tuple[str, ...] = (),
                          partial_gaps: tuple[tuple[str, int, int], ...] = (),
                          unanswered: tuple[str, ...] = (), captions=None) -> str:
    from collections import Counter

    copy = RESEARCH_LABELS | {key: _inline(text) for key, text in (captions or {}).items()
                              if key in RESEARCH_LABELS and isinstance(text, str) and text.strip()}

    from nullion.evidence_alignment import displayed_quote_span

    from nullion.preferences import time_presentation_context

    policy = None
    sections = []
    leads = []
    link_only = {}
    frequency = Counter(item.source_url for item in items if item.cite_origin)
    headings = [_item_heading(row) for row in items]
    titles = Counter(headings)
    # Consolidate a source only when all its rows can be attributed
    # unambiguously. Identical display names need their own inline citation.
    inline_sources = {item.source_url for item, heading in zip(items, headings, strict=True)
                      if titles[heading] > 1 or any(
        f.kind == 'source_link' and f.value == item.source_url and f.link_authority in ('publisher', 'item_page')
        for f in item.fields)}
    shared_sources = {}
    # Group the same cited sentence only for the items that actually share it.
    owners = {}
    if len(items) > 1:
        for item, heading in zip(items, headings, strict=True):
            for field in item.fields:
                if field.kind == 'fact' and field.statement and not field.year_missing:
                    pair = field.statement, field.source_url or item.source_url, field.confirmed, bool(item.unconfirmed_eligibility)
                    owners.setdefault(pair, {})[heading] = None
    shared_statements = {pair: names for pair, names in owners.items()
                         if len(names) > 1 and all(titles[name] == 1 for name in names)}
    year_note = False
    # A schedule excerpt already explains its missing year. Keep unrelated gaps.
    gaps = []
    for item in items:
        labels = list(item.unconfirmed_eligibility)
        for field in item.fields:
            if field.year_missing and field.label in labels:
                labels.remove(field.label)
        gaps.append(labels)
    lead_eligibility = [set(labels) for labels in gaps if labels]
    common_gaps = set.intersection(*lead_eligibility) if len(lead_eligibility) == len(items) > 1 else set()
    ordered_common_gaps = dict.fromkeys(label for labels in gaps for label in labels if label in common_gaps)
    for item, heading, labels_left in zip(items, headings, gaps, strict=True):
        source_labels = {item.source_url: {}} if item.cite_origin else {}
        if source_labels and item.publisher_site_name:
            host = (urlsplit(item.source_url).hostname or '').removeprefix('www.')
            site = _inline(literal_attachment_text(item.publisher_site_name))
            label = f'{site} · {host}' if host and site.casefold() != host.casefold() else host or site
            source_labels[item.source_url][label] = None
        elif source_labels and item.source_is_supporting:
            source_labels[item.source_url][copy['supporting']] = None
        for field in item.fields:
            if (field.kind == 'source_link' and field.value
                    and (field.value == item.source_url or not field.included_in_listing or field.statement)):
                labels = source_labels.setdefault(field.value, {})
                # A requested label is not evidence of who owns a page.
                # The main link identifies its host unless the publisher is known.
                if field.link_authority == 'supporting_source' or (
                        field.value == item.source_url and (item.source_is_supporting or field.link_authority == 'item_page')):
                    continue
                labels[_inline(field.label)] = None
        rendered = {url: _link(url, ' / '.join(labels)) if labels else render_research_source_link(url)
                    for url, labels in source_labels.items()}
        if item.source_url in rendered and frequency[item.source_url] > 1 and item.source_url not in inline_sources:
            shared_sources.setdefault(rendered.pop(item.source_url), []).append(heading)
        links = list(rendered.values())
        facts, paragraphs = [], []
        exact_facts = {}
        # Several fields can repeat a complete detail in a longer sentence.
        # Keep each source and every independent or uncertain claim.
        statements = {(field.statement, field.source_url or item.source_url) for field in item.fields
                      if field.kind == 'fact' and field.confirmed and field.statement}
        repeated = {(short, url) for short, url in statements
                    if any(owner == url and len(long) > len(short) and short in long
                           and displayed_quote_span(long, short) is not None for long, owner in statements)}
        partial_excerpts = {(field.value, field.source_url or item.source_url)
                            for field in item.fields if field.value is not None and not field.statement}
        cited = set(source_labels)
        if item.listing_excerpt:
            facts.append(f'From the listing — {_inline(item.listing_excerpt)}')
        for field in item.fields:
            if (field.included_in_listing and not field.statement
                    or field.kind == "fact" and not field.year_missing and heading in shared_statements.get(
                        (field.statement, field.source_url or item.source_url, field.confirmed, bool(item.unconfirmed_eligibility)), ())
                    or field.confirmed and (field.statement, field.source_url or item.source_url) in repeated
                    or (field.kind == 'fact' and not field.year_missing and field.source_url in (None, item.source_url)
                        and (field.statement or field.value) in (item.title, item.listing_excerpt))):
                continue
            label = _inline(field.label)
            if field.section_title:
                label = f'{label} · {_inline(field.section_title)}'
            if field.kind != 'source_link' and (field.value is not None or field.statement):
                citation = ''
                if field.source_url and field.source_url not in cited:
                    citation = ' ' + render_research_source_link(field.source_url)
                    cited.add(field.source_url)
                if field.statement:
                    if field.value is None:
                        excerpt = (field.statement, field.source_url or item.source_url)
                        if field.year_missing or excerpt not in partial_excerpts:
                            partial_excerpts.add(excerpt)
                            year_note |= field.year_missing
                            prefix = label if field.year_missing else copy["excerpt"]
                            marker = " †" if field.year_missing else ""
                            facts.append(f'{prefix} — {_inline(field.statement)}{marker}{citation}')
                    else:
                        paragraph = f'{_inline(field.statement)}{citation}'
                        if paragraph not in paragraphs:
                            paragraphs.append(paragraph)
                else:
                    # Multiple fields can cite the same literal passage.
                    display = field.value
                    if field.year_missing:
                        display += ' †'
                        year_note = True
                    if field.occurrence or field.source_day:
                        policy = policy or time_presentation_context()
                        display = _display_schedule(field, policy)
                    if not field.day_only and field.source_day and field.occurrence == field.source_day.isoformat():
                        display += ' · ' + copy['no_clock']
                    key = (display, field.source_url or item.source_url)
                    labels, _ = exact_facts.setdefault(key, ({}, citation))
                    labels[label] = None
        facts.extend(f"{' / '.join(labels)} — {_inline(value)}{citation}"
                     for (value, _), (labels, citation) in exact_facts.items())
        has_direct_page = item.direct_page in cited
        if item.listed_url and item.listed_url not in cited and not has_direct_page:
            links.append(_link(item.listed_url, copy["listed"]) + (f' ({copy["unchecked"]})' if item.source_is_supporting else ''))
            cited.add(item.listed_url)
        links.extend(_link(url, copy["related"]) for url in item.related_links if url not in cited)
        if not facts and not paragraphs and not item.unconfirmed_eligibility:
            # Group identical display headings only. Never transfer claims between records.
            index, grouped = link_only.setdefault(heading, (len(sections), {}))
            grouped.update(dict.fromkeys(links))
            sections[index:index + 1] = [ReplySection(heading=heading, lines=(' · '.join(grouped),))]
            continue
        details = [*facts, *paragraphs]
        footer = [' · '.join(links)] if links else []
        individual_gaps = [_inline(label) for label in labels_left if label not in common_gaps]
        if individual_gaps:
            footer.append(copy["missing"] + ' — ' + ' · '.join(individual_gaps))
        target = leads if item.unconfirmed_eligibility else sections
        if len(details) > 1:
            target.append(ReplySection(heading=heading, lines=tuple(details[:1]),
                                       items=tuple(details[1:]), unordered=True, paragraphs=tuple(footer)))
        else:
            target.append(ReplySection(heading=heading, lines=tuple(details + footer)))
    sections.extend(leads)
    if ordered_common_gaps:
        limits = ' · '.join(map(_inline, ordered_common_gaps))
        sections.append(ReplySection(lines=(copy["missing"] + ' — ' + limits,)))
    if listing:
        sections.append(_research_listing_section(listing, include_source=all(
            item.source_url != listing.source_url for item in items)))
    if not sections:
        return ''
    notes = [source + (
             '' if len(names) == len(items) else ' — ' + ', '.join(names))
             for source, names in shared_sources.items()]
    for (statement, url, confirmed, _), names in shared_statements.items():
        citation = '' if url in frequency else ' ' + render_research_source_link(url)
        scope = '' if len(names) == len(items) else ' — ' + ', '.join(names)
        prefix = '' if confirmed else copy['excerpt'] + ' — '
        notes.append(f'{prefix}{_inline(statement)}{citation}{scope}')
    if year_note:
        notes.append(copy["year_note"])
    missing = dict.fromkeys((*unavailable_links, *unavailable_details))
    if missing:
        caption = 'missing' if unavailable_links and unavailable_details else 'links' if unavailable_links else 'details'
        notes.append(copy[caption] + ' — ' + ' · '.join(map(_inline, missing)))
    notes.extend(f"{_inline(label)} · {copy['missing']} ({count}/{total})"
                 for label, count, total in partial_gaps)
    notes.extend(copy['pending'] + ' — ' + _inline(description) for description in unanswered)
    if notes:
        sections.append(ReplySection(lines=tuple(notes)))
    return render_user_message(UserMessage(kind='research', sections=tuple(sections)))


@dataclass(frozen=True)
class ResearchListingExcerpt:
    source_url: str
    columns: tuple[str, ...]
    rows: tuple[tuple[str, ...], ...]
    linked_rows: tuple[tuple[tuple[str, ...], str], ...] = ()
    source_title: str = ''


def _research_listing_section(excerpt: ResearchListingExcerpt, *, include_source: bool) -> ReplySection:
    rows = tuple(' · '.join(f'{_inline(header)}: {_inline(cell)}' if header else _inline(cell)
        for header, cell in zip(excerpt.columns, row, strict=True) if cell) for row in excerpt.rows)
    linked_rows = tuple(' — '.join(filter(None, (_link(url, _inline(lines[0])),
                        ' · '.join(_inline(line) for line in lines[1:]))))
                        for lines, url in excerpt.linked_rows)
    source = (_link(excerpt.source_url, _inline(excerpt.source_title)) if excerpt.source_title
              else render_research_source_link(excerpt.source_url))
    return ReplySection(heading='From the captured listing', items=(*rows, *linked_rows),
                        paragraphs=(source,) if include_source else ())
