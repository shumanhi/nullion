"""Confirm a date that a page shows without a year, or relative to when it was read.

This runs only when `research_dates` cannot read the quote. The answer is always a date
that the item's own page declares about itself in its structured data: the start of its
one event, or its publication date. The quote only has to agree with it. Without such a
date, or when the two differ, the field stays unconfirmed. Labels, tables, headings and
the words near a date are never used, because they can belong to another record.
"""

from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, tzinfo
from functools import cached_property, lru_cache
import re
import unicodedata
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from jsonpointer import JsonPointer

from nullion.research_dates import COMMON_LANGUAGES, _YEAR, _clock_time, _interval_start, relative_calendar_day


_QUOTE_LIMIT = 160
_CLOCK = re.compile(
    r'(?<![\d:.,/$€£¥])(?:\d{1,2}(?::[0-5]\d)?\s?[ap]\.?m\.?(?![^\W\d_])|(?:[01]?\d|2[0-3]):[0-5]\d(?![\d:]))',
    re.IGNORECASE)
_RANGE_BEFORE = re.compile(r'(?<![\d:.,/])(\d{1,2}(?::[0-5]\d)?)\s*[-–—]\s*$')
_RANGE = re.compile(r'\s*[-–—]\s*|\s+to\s+', re.IGNORECASE)
_NUMERIC_DAY = re.compile(r'(?<![\w./-])(\d{1,2})([./-])(\d{1,2})\2((?:19|20)\d\d)(?![\w/-]|[.]\d)')
_ZONE = re.compile(r'[^\S\n]*[·•|,]?[^\S\n]*\(?((?:GMT|UTC)(?:\s?[+-]\d{1,2}(?::?\d{2})?)?|[A-Z][A-Za-z]+/[A-Z][A-Za-z_/]+|[A-Z]{2,5})\)?')
_DAY_NUMBER = re.compile(r'(?<![\w./:-])(\d{1,2})(?:st|nd|rd|th|er|o|a|°)?(?![\w/:]|[.,-]\d)', re.IGNORECASE)
_EAST_ASIAN_DAY = re.compile(r'(?:(\d{4})[年년]\s?)?(\d{1,2})[月월]\s?(\d{1,2})[日일](?:\s*\(?([^\W\d_]+)\)?)?')
# Words that only join a day to its month or its clock.
_JOINING = frozenset('of on the de del di do le el la il den der am em'.split())
_BEFORE_CLOCK = re.compile(r'(?:[\s·•|,@]|(?<!\w)(?:at|um|à|às|alle|a las)(?=\s*$))+$', re.IGNORECASE)


@dataclass(frozen=True)
class PageClock:
    """What one captured page declares about its own dates, for one item."""

    titles: tuple[str, ...] = ()
    captured: datetime | None = None
    published: datetime | date | None = None
    event: datetime | date | None = None
    zone: tzinfo | None = None
    name: str = ''

    @classmethod
    def read(cls, output, pointer, zone, name=''):
        """Follow the cited record to its own page. An item names that page by capture ID."""
        from nullion.evidence_alignment import event_names_item
        from nullion.plugins.browser_plugin.page_metadata import EVENT_DATE_LABEL

        page = _owning_page(output, pointer)
        if page is None:
            return None
        titles = tuple(dict.fromkeys(title for key in ('document_title', 'primary_heading')
                                     if isinstance(title := page.get(key), str) and title.strip()))
        # A page with several events, or with an event of another name, has no start for this item.
        event_name = next((row.get('event_name') for row in page.get('structured_metadata') or ()
                           if isinstance(row, dict) and row.get('label') == EVENT_DATE_LABEL), None)
        several = (page.get('structured_event_records') or page.get('publisher_collection')
                   or name and not event_names_item(event_name, name))
        event = None if several else _declared(_property(page, EVENT_DATE_LABEL))
        if event is None and not page.get('structured_event_records') and not page.get('publisher_collection'):
            event = _followed_event(page, titles, name)
        return cls(titles, _captured(page.get('captured_at'), zone), _declared(page.get('article_published_at')),
                   event, zone, name)

    @cached_property
    def about_item(self):
        """Whether this page is the item's own page, not one that only mentions it."""
        from nullion.evidence_alignment import matches_page_title

        return any(matches_page_title(self.name, title) for title in self.titles)


def _owning_page(output, pointer):
    from nullion.source_context_projection import rendered_document

    parts = JsonPointer(pointer).get_parts()
    if not isinstance(output, dict):
        return None
    documents = [row for row in output.get('documents') or () if isinstance(row, dict)]
    if parts[:1] == ['documents'] and len(parts) >= 3:
        return JsonPointer.from_parts(parts[:2]).resolve(output)
    if parts[:1] == ['items'] and len(parts) >= 3:
        item = JsonPointer.from_parts(parts[:2]).resolve(output)
        capture, address = item.get('capture_id'), item.get('source_page_url')
        # A page read only for its listing leaves a page receipt without a document.
        for rows, url_key in ((documents, 'url'), (output.get('pages') or (), 'page_url')):
            owners = [row for row in rows if isinstance(row, dict) and (
                row.get('capture_id') == capture if capture else address and row.get(url_key) == address)]
            if len(owners) == 1:
                return owners[0]
        return None
    return rendered_document(output)


def _captured(value, zone):
    if type(value) not in (int, float) or not isinstance(zone, tzinfo):
        return None
    try:
        return datetime.fromtimestamp(value, zone)
    except (OverflowError, OSError, ValueError):
        return None


def _property(page, label):
    """The one structured value with this label."""
    values = {row['value'] for row in page.get('structured_metadata') or ()
              if isinstance(row, dict) and row.get('label') == label and isinstance(row.get('value'), str)}
    return values.pop() if len(values) == 1 else None


def _followed_event(page, titles, name):
    """The start of the event at this page's address without its query, if nothing says the query picks another."""
    from nullion.evidence_alignment import event_names_item

    event = page.get('followed_event')
    if not isinstance(event, dict) or not event.get('name') or name and not event_names_item(event['name'], name):
        return None
    start = _declared(event.get('start'))
    years = {int(year) for text in (*titles, page.get('url') or '') for year in re.findall(r'(?<!\d)(?:19|20)\d\d(?!\d)', text)}
    return start if start and (not years or start.year in years) else None


def _declared(value):
    """A structured ISO date or instant. Placeholders such as year 1 are neither."""
    try:
        stamp = date.fromisoformat(value) if len(value) == 10 else datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return None
    return stamp if 1900 <= stamp.year <= 2200 else None


def local_zone(*names):
    """The first named zone that this computer knows."""
    for name in filter(None, names):
        try:
            return ZoneInfo(name)
        except (ValueError, ZoneInfoNotFoundError):
            continue
    return None


def _tidy(text):
    return unicodedata.normalize('NFKC', text or '')


def _quoted(quote, page):
    quote = _tidy(quote).strip()
    return quote if page is not None and len(quote) <= _QUOTE_LIMIT else ''


@dataclass(frozen=True)
class _Day:
    """One displayed calendar day. A short weekday name can mean different days in different languages."""

    month: int
    number: int
    year: int | None = None
    weekdays: frozenset[int] = field(default_factory=frozenset)


@lru_cache(maxsize=1)
def _calendar_words():
    """Month and weekday names, each with every meaning it has in a common language."""
    from dateparser.data.languages_info import language_order
    from dateparser.languages import default_loader

    names = ('january february march april may june july august september october november december'.split(),
             'monday tuesday wednesday thursday friday saturday sunday'.split())
    found = {}, {}
    for locale in default_loader.get_locales(languages=list(language_order[:COMMON_LANGUAGES])):
        for words, keys in zip(found, names, strict=True):
            for number, key in enumerate(keys):
                for name in locale.info.get(key, ()):
                    words.setdefault(name.casefold(), set()).add(number)
    return tuple({name: frozenset(meanings) for name, meanings in words.items()} for words in found)


@lru_cache(maxsize=4096)
def _whole_day(text):
    """The day that the whole text names, or None if it holds anything else."""
    text = ' '.join(text.split())
    months, weekdays = _calendar_words()
    if match := _EAST_ASIAN_DAY.fullmatch(text):
        year, month, number, label = match.groups()
        meanings = weekdays.get(label.casefold(), frozenset()) if label else frozenset()
        if label and not meanings or not 1 <= int(month) <= 12:
            return None
        return _Day(int(month), int(number), int(year) if year else None, meanings)
    years = _YEAR.findall(text)
    rest = _YEAR.sub(' ', text)
    numbers = _DAY_NUMBER.findall(rest)
    if len(years) > 1 or len(numbers) != 1:
        return None
    rest = _DAY_NUMBER.sub(' ', rest)
    if re.search(r'[^\w\s.,()]', ''.join(c for c in rest if not unicodedata.category(c).startswith('M'))):
        return None
    words = [word for word in re.split(r'[\s.,()]+', rest.casefold()) if word and word not in _JOINING]
    readings = set()
    for at, word in enumerate(words):
        others = words[:at] + words[at + 1:]
        # A name that is also a weekday is a month only beside another weekday.
        if (len(months.get(word, ())) != 1 or len(others) > 1 or word in weekdays and not others
                or others and others[0] not in weekdays):
            continue
        month, = months[word]
        readings.add(_Day(month + 1, int(numbers[0]), int(years[0]) if years else None,
                          weekdays[others[0]] if others else frozenset()))
    return readings.pop() if len(readings) == 1 else None


def _numeric_days(text):
    """Both days that a numeric date such as 12/1/2026 can name."""
    if not (match := _NUMERIC_DAY.fullmatch(text)):
        return set()
    first, _, second, year = match.groups()
    return {day for month, number in ((first, second), (second, first)) if (day := _on(int(year), int(month), int(number)))}


def _on(year, month, day):
    try:
        return date(year, month, day)
    except ValueError:
        return None


def _first_clock(text):
    """(first start, text before it, text after its range). A start that could be morning or evening is None."""
    clock = _CLOCK.search(text)
    before, first, after = text[:clock.start()], clock.group(), text[clock.end():]
    if opening := _RANGE_BEFORE.search(before):
        hours = _span(opening.group(1), first)
        return hours and hours[0], before[:opening.start()], after
    if (dash := _RANGE.match(after)) and (end := _CLOCK.match(after, dash.end())):
        hours = _span(first, end.group())
        return hours and hours[0], before, after[end.end():]
    clear = re.search(r'[ap]\.?\s?m', first, re.IGNORECASE) or _daylong(first)
    return _clock_time(first) if clear else None, before, after


def _names_day(text, day, page):
    """Whether the text is this day and nothing else."""
    text = _BEFORE_CLOCK.sub('', text).strip()
    if numeric := _numeric_days(text):
        return day in numeric
    shown = _whole_day(text)
    if shown is None:
        return bool(page.captured and text.isalpha()
                    and relative_calendar_day(text, page.captured.date().isoformat()) == day)
    return ((shown.month, shown.number) == (day.month, day.day) and shown.year in (None, day.year)
            and (not shown.weekdays or day.weekday() in shown.weekdays))


def event_start(quote, page):
    """The structured start of the page's own event, when the quote shows that same start and nothing else.

    The quote has to match the local time that the page declared. The reader's zone
    counts only when the quote names it. A page can list another showing at the clock
    that this one has elsewhere, so an unnamed zone never explains a difference.
    """
    quote = _quoted(quote, page)
    if not quote or page.event is None or not page.about_item:
        return None
    timed = isinstance(page.event, datetime)
    # Some pages mark a local time as UTC, so a UTC start needs a named zone.
    local = not timed or not page.event.tzinfo or bool(page.event.utcoffset())
    if not _CLOCK.search(quote):
        day = page.event.date() if timed else page.event
        return day if local and _names_day(quote, day, page) else None
    clock, before, after = _first_clock(quote)
    zoned = _ZONE.match(after)
    if clock is None or not timed or (after[zoned.end():] if zoned else after).strip():
        return None
    readings = [page.event] if local else []
    if zoned and page.event.tzinfo and page.zone:
        readings.append(page.event.astimezone(page.zone))
    return next((stamp for stamp in readings
                 if stamp.time().replace(second=0, microsecond=0) == clock and _names_day(before, stamp.date(), page)
                 and (not zoned or _same_zone(zoned.group(1), stamp.tzinfo or page.zone, stamp.date()))), None)


@lru_cache(maxsize=1024)
def _elapsed(phrase):
    """How long ago a phrase says something happened. A bare duration says nothing about the past."""
    from dateparser import DateDataParser

    if not re.search(r'\d', phrase) or not re.search(r'[^\W\d_]', phrase):
        return None
    base = datetime(2024, 1, 15, 12)
    read = {DateDataParser(settings={'PARSERS': ['relative-time'], 'RELATIVE_BASE': base,
                                     'PREFER_DATES_FROM': side}).get_date_data(phrase).date_obj
            for side in ('past', 'future')}
    stamp = read.pop() if len(read) == 1 else None
    return base - stamp if stamp and not stamp.tzinfo else None


def published_day(quote, page):
    """The structured publication day of the item's own page, when the quote shows the same day."""
    quote = _quoted(quote, page)
    if not quote or page.published is None or not page.about_item:
        return None
    declared = day = page.published
    if isinstance(day, datetime):
        declared, day = day.date(), (day.astimezone(page.zone) if day.tzinfo and page.zone else day).date()
    # Near midnight the reader's day can differ from the declared one, and a shown day fits neither for certain.
    if _names_day(quote, day, page):
        return day if day == declared else None
    # Midnight is often only a date with a clock added, so it says nothing about hours.
    if day != declared and page.published.time() == time(0):
        return None
    if not page.captured or _CLOCK.search(quote) or (elapsed := _elapsed(quote)) is None:
        return None
    if elapsed < timedelta(0):
        return None
    # The display drops the rest of its last unit.
    unit = next((unit for unit in (timedelta(days=1), timedelta(hours=1), timedelta(minutes=1)) if not elapsed % unit),
                timedelta(seconds=1))
    shown = {(page.captured - elapsed).date(), (page.captured - elapsed - unit).date()}
    return day if day in shown else None


def _same_zone(label, zone, day):
    """Whether a displayed zone is the one the request compares in."""
    if zone is None:
        return False
    noon = datetime.combine(day, time(12), zone)
    if '/' in label:
        named = local_zone(label)
        return named is not None and noon.astimezone(named).utcoffset() == noon.utcoffset()
    if label[:3] in ('GMT', 'UTC'):
        parts = re.search(r'([+-])(\d{1,2}):?(\d{2})?$', label)
        offset = timedelta(hours=int(parts[2]), minutes=int(parts[3] or 0)) if parts else timedelta(0)
        return noon.utcoffset() == (-offset if parts and parts[1] == '-' else offset)
    name = noon.tzname() or ''
    return label == name or (len(name) == 3 and label == name[0] + name[-1])


def _span(first, last):
    """Both ends of a displayed range of clocks, or None when either could be morning or evening."""
    marked = [bool(re.search(r'[ap]\.?\s?m', text, re.IGNORECASE)) for text in (first, last)]
    if marked == [True, False] or not any(marked) and not _daylong(first, last):
        return None
    ends = _interval_start(first, last) if marked == [False, True] else _clock_time(first), _clock_time(last)
    return None if None in ends else ends


def _daylong(*clocks):
    """Whether one of these clocks can only be a 24-hour one, which settles the others."""
    return any(text.startswith('0') or int(text.split(':')[0]) > 12 for text in clocks)
